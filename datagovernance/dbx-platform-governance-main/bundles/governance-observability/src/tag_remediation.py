# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # Governed tag remediation
# MAGIC
# MAGIC Loops over every table, view, materialized view and streaming table in the configured catalogs, compares its table-level tags with the required governed tags for its layer (same rules as the `rules` CTE in `resources/dashboards/governed_tag_compliance.dashboard.yml`), and assigns default values for missing tags. Existing tag values are never overwritten.
# MAGIC
# MAGIC * `dry_run = true` (default): report only, no changes.
# MAGIC * `dry_run = false`: apply the missing tags with `ALTER ... SET TAGS`.
# MAGIC * Defaults: `not_defined` (restricts access through the ABAC policies), except `aal_quality_tier`, which is taken from the schema layer suffix (raw / bronze / silver / gold; `not_defined` otherwise).
# MAGIC * Landing-layer objects (`_raw`, `_bronze`, `_quarantine`) require `aal_source_system`, not `aal_business_domain`. Its value is never inferred from the schema name; missing values are set to `not_defined`.
# MAGIC * A default that is not an allowed value of its tag policy is skipped and reported.
# MAGIC * Objects the run-as identity has no MANAGE on (not owner, no MANAGE / ALL PRIVILEGES grant, not owner of the parent schema or catalog) are skipped and flagged as outliers; this should not happen. Outliers and apply errors fail the run.
# MAGIC
# MAGIC Results go to the job output only. A future extension may write them to a log table (e.g. `<core_catalog>.platform_governance.tag_remediation_log`) so the dashboard can show remediation history.
# COMMAND ----------
import re

dbutils.widgets.text("catalogs", "aal_dev_core,aal_dev_idp,aal_dev_default", "Catalogs (comma-separated)")
dbutils.widgets.dropdown("dry_run", "true", ["true", "false"], "Dry run (report only)")
dbutils.widgets.text("max_workers", "8", "Parallel ALTER statements")

CATALOGS = [c.strip() for c in dbutils.widgets.get("catalogs").split(",") if c.strip()]
DRY_RUN = dbutils.widgets.get("dry_run").strip().lower() != "false"
MAX_WORKERS = max(1, int(dbutils.widgets.get("max_workers")))

# Catalog names are interpolated into SQL: allow plain identifiers only.
for c in CATALOGS:
    if not re.fullmatch(r"[A-Za-z0-9_\-]+", c):
        raise ValueError(f"Invalid catalog name: {c!r}")

RUN_AS = spark.sql("SELECT current_user()").first()[0]
print(f"run as: {RUN_AS}\ncatalogs: {CATALOGS}\ndry_run: {DRY_RUN}\nmax_workers: {MAX_WORKERS}")
# COMMAND ----------
# Keep in sync with the `rules` CTE of the governed_tag_compliance dashboard.
# Further tags (e.g. a sub-domain or data-domain tag) can be added to a layer group
# here; they get DEFAULT_VALUE unless a rule is added to default_value().
LAYER_RE = re.compile(r"_(raw|bronze|silver|gold|quarantine)$")
LAYER_GROUPS = {"silver": "curated", "gold": "curated", "raw": "landing", "bronze": "landing", "quarantine": "landing"}
REQUIRED_TAGS = {
    "curated": ["aal_quality_tier", "data_classification", "pii_present", "aal_business_domain"],
    "landing": ["aal_source_system", "data_classification", "pii_present", "aal_quality_tier", "aal_backup_policy"],
    "all": ["retention_class"],
}
DEFAULT_VALUE = "not_defined"

def layer_of(schema_name: str) -> str:
    m = LAYER_RE.search(schema_name.lower())
    return m.group(1) if m else "unclassified"

def required_tags(layer: str) -> list:
    return REQUIRED_TAGS.get(LAYER_GROUPS.get(layer, "unclassified"), []) + REQUIRED_TAGS["all"]

def default_value(tag: str, layer: str) -> str:
    # aal_quality_tier follows the schema layer suffix when it is an allowed value.
    if tag == "aal_quality_tier" and layer in ("raw", "bronze", "silver", "gold"):
        return layer
    if tag == "aal_source_system":
        return DEFAULT_VALUE
    return DEFAULT_VALUE
# COMMAND ----------
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
ALLOWED = {}  # tag key -> set of allowed values (empty set = any value)
token = None
while True:
    resp = w.api_client.do("GET", "/api/2.1/tag-policies", query={"page_token": token} if token else None)
    for p in resp.get("tag_policies", []):
        ALLOWED[p["tag_key"]] = {v["name"] for v in p.get("values", []) or []}
    token = resp.get("next_page_token")
    if not token:
        break

all_required = sorted({t for tags in REQUIRED_TAGS.values() for t in tags})
for t in all_required:
    if t not in ALLOWED:
        print(f"WARNING: {t} is not a governed tag (no tag policy)")
    elif ALLOWED[t] and DEFAULT_VALUE not in ALLOWED[t]:
        print(f"WARNING: {DEFAULT_VALUE!r} is not an allowed value of {t}; missing {t} tags will be skipped")

def is_allowed(tag: str, value: str) -> bool:
    vals = ALLOWED.get(tag)
    return vals is not None and (not vals or value in vals)
# COMMAND ----------
# One row per table/view with its table tags and whether the run-as identity can manage it.
# information_schema only lists objects the identity can see at all.
def q_ident(*parts):
    return ".".join("`" + p.replace("`", "``") + "`" for p in parts)

def inventory_sql(cat: str) -> str:
    c = q_ident(cat)
    return f"""
SELECT t.table_catalog AS catalog_name, t.table_schema AS schema_name, t.table_name, t.table_type, t.table_owner AS owner,
  coalesce(tg.tags, map()) AS tags,
  (t.table_owner = current_user() OR is_account_group_member(t.table_owner)) AS is_owner,
  (s.schema_owner = current_user() OR is_account_group_member(s.schema_owner)
    OR k.catalog_owner = current_user() OR is_account_group_member(k.catalog_owner)) AS is_parent_owner,
  coalesce(p.has_manage, false) AS has_manage_grant
FROM {c}.information_schema.tables t
JOIN {c}.information_schema.schemata s ON s.schema_name = t.table_schema
CROSS JOIN (SELECT catalog_owner FROM {c}.information_schema.catalogs WHERE catalog_name = '{cat}') k
LEFT JOIN (SELECT schema_name, table_name, map_from_entries(collect_list(struct(lower(tag_name), tag_value))) AS tags
           FROM {c}.information_schema.table_tags GROUP BY ALL) tg
  ON tg.schema_name = t.table_schema AND tg.table_name = t.table_name
LEFT JOIN (SELECT table_schema, table_name, true AS has_manage FROM {c}.information_schema.table_privileges
           WHERE privilege_type IN ('MANAGE', 'ALL_PRIVILEGES') AND (grantee = current_user() OR is_account_group_member(grantee))
           GROUP BY ALL) p
  ON p.table_schema = t.table_schema AND p.table_name = t.table_name
WHERE t.table_schema <> 'information_schema'"""

inv = None
for cat in CATALOGS:
    df = spark.sql(inventory_sql(cat))
    inv = df if inv is None else inv.unionByName(df)
objects = inv.toPandas()
objects["full_name"] = objects.catalog_name + "." + objects.schema_name + "." + objects.table_name
objects["layer"] = objects.schema_name.map(layer_of)
objects["can_manage"] = objects.is_owner | objects.is_parent_owner | objects.has_manage_grant
print(f"objects in scope: {len(objects)}")
display(objects.groupby(["catalog_name", "table_type", "can_manage"]).size().reset_index(name="objects"))
# COMMAND ----------
import pandas as pd

plan_rows, skipped_rows = [], []
for o in objects.itertuples():
    existing = dict(o.tags or {})
    for tag in required_tags(o.layer):
        if tag in existing:
            continue  # never overwrite an existing value
        value = default_value(tag, o.layer)
        if not is_allowed(tag, value):
            skipped_rows.append({"full_name": o.full_name, "tag": tag, "value": value, "reason": "default not allowed by tag policy"})
        else:
            plan_rows.append({"full_name": o.full_name, "catalog_name": o.catalog_name, "schema_name": o.schema_name,
                              "table_name": o.table_name, "table_type": o.table_type, "layer": o.layer,
                              "can_manage": o.can_manage, "tag": tag, "value": value})

plan = pd.DataFrame(plan_rows, columns=["full_name", "catalog_name", "schema_name", "table_name", "table_type", "layer", "can_manage", "tag", "value"])
skipped = pd.DataFrame(skipped_rows, columns=["full_name", "tag", "value", "reason"])

# Outliers: the run-as identity cannot manage the object. Flagged for every such object, whether or not tags are missing.
outliers = objects.loc[~objects.can_manage, ["full_name", "table_type", "owner"]]
for r in outliers.itertuples():
    print(f"WARNING: {RUN_AS} has no MANAGE on {r.full_name} (owner {r.owner}); skipped")

actionable = plan[plan.can_manage]
print(f"missing tag assignments: {len(plan)} on {plan.full_name.nunique()} objects")
print(f"  applicable (MANAGE): {len(actionable)} on {actionable.full_name.nunique()} objects")
print(f"  blocked by missing MANAGE: {len(plan) - len(actionable)}")
print(f"skipped (default not allowed): {len(skipped)}")
print(f"MANAGE outliers: {len(outliers)}")
if len(plan):
    display(plan.groupby(["tag", "value"]).size().reset_index(name="assignments"))
if len(skipped):
    display(skipped.groupby(["tag", "value", "reason"]).size().reset_index(name="assignments"))
if len(outliers):
    display(outliers)
# COMMAND ----------
from concurrent.futures import ThreadPoolExecutor

ALTER_KEYWORD = {"VIEW": "VIEW", "METRIC_VIEW": "VIEW", "MATERIALIZED_VIEW": "MATERIALIZED VIEW", "STREAMING_TABLE": "STREAMING TABLE"}

def q_lit(s: str) -> str:
    return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"

def alter_stmt(g: pd.DataFrame) -> str:
    r = g.iloc[0]
    kw = ALTER_KEYWORD.get(r.table_type, "TABLE")
    tags = ", ".join(f"{q_lit(t)} = {q_lit(v)}" for t, v in zip(g.tag, g.value))
    return f"ALTER {kw} {q_ident(r.catalog_name, r.schema_name, r.table_name)} SET TAGS ({tags})"

statements = [(name, alter_stmt(g)) for name, g in actionable.groupby("full_name")]
errors = []

if DRY_RUN:
    print(f"DRY RUN: {len(statements)} ALTER statements would be executed. Examples:")
    for _, s in statements[:10]:
        print("  " + s)
else:
    def run(item):
        name, stmt = item
        try:
            spark.sql(stmt)
            return None
        except Exception as e:
            return {"full_name": name, "statement": stmt, "error": str(e).split("\n")[0][:500]}
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        errors = [r for r in pool.map(run, statements) if r]
    print(f"applied: {len(statements) - len(errors)} objects, failed: {len(errors)}")
    if errors:
        display(pd.DataFrame(errors))
# COMMAND ----------
summary = {
    "run_as": RUN_AS,
    "dry_run": DRY_RUN,
    "objects_in_scope": len(objects),
    "missing_tag_assignments": len(plan),
    "objects_to_tag": len(statements),
    "skipped_default_not_allowed": len(skipped),
    "manage_outliers": len(outliers),
    "apply_errors": len(errors),
}
print(summary)

# Flag outliers by failing the run, so the job's failure notifications fire.
problems = []
if len(outliers):
    problems.append(f"{len(outliers)} objects without MANAGE for {RUN_AS}")
if errors:
    problems.append(f"{len(errors)} ALTER statements failed")
if problems:
    raise RuntimeError("Tag remediation finished with outliers: " + "; ".join(problems))
