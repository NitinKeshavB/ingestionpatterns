"""Generate IDP schema definitions with governed tags and table-attached reader grants.

Reads the hub and mart IDP domain tagging mappings in scripts/data/ (one row
per column) and writes one definitions file per IDP schema:

    configs/definitions/catalogs/idp/schemas/<schema>.yml

Every table gets the table-level governed tags of TABLE_TAGS (CSV column ->
governed tag key) and each column its aal_pii_category tag, except `none` (not
assigned; such columns are omitted). Values are checked
against the governed tag allowed_values in configs/resources/governed_tags/.
Tables with an aal_business_domain get a grants|idp|table_reader for the
<domain>-<aal_quality_tier>-reader group, and each schema one
grants|idp|schema_reader per (domain, tier) present so readers get USE SCHEMA.
table_status / column_status are informational (verification tracking) and only
surface as comments on unverified entries. data_owner and cost_center are retained as
CSV metadata but never assigned because the governed tags do not support free-text
values. Also rewrites the generated
`schemas:` block of configs/definitions/catalogs/aal_idp.yml.

Usage:
    python scripts/generate_idp_reader_policies.py [--csv PATH]...
"""

from __future__ import annotations

import argparse
import csv
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CSVS = (
    REPO_ROOT / "scripts" / "data" / "idp_domain_tagging_hub.csv",
    REPO_ROOT / "scripts" / "data" / "idp_domain_tagging_mart.csv",
)
GOVERNED_TAGS_DIR = REPO_ROOT / "configs" / "resources" / "governed_tags"
SCHEMAS_DIR = REPO_ROOT / "configs" / "definitions" / "catalogs" / "idp" / "schemas"
CATALOG_FILE = REPO_ROOT / "configs" / "definitions" / "catalogs" / "aal_idp.yml"
BEGIN_MARKER = "        # BEGIN GENERATED IDP schemas (scripts/generate_idp_reader_policies.py)"
END_MARKER = "        # END GENERATED IDP schemas"

# aal_business_domain value -> (domain_slug, domain_grp_slug, domain_name).
# Slugs match definitions/catalogs/aal_core.yml and the groups_<env>.yaml files.
DOMAINS = {
    "customer": ("customer", "customer", "Customer"),
    "distribution": ("distribution", "distribution", "Distribution"),
    "product": ("product", "product", "Product"),
    "contract_underwriting": ("contract_underwriting", "cntrct-uw", "Contract and Underwriting"),
    "claim": ("claim", "claim", "Claim"),
    "billing_payments": ("billing_payments", "billing-payments", "Billing and Payments"),
    "reinsurance": ("reinsurance", "reinsurance", "Reinsurance"),
    "finance": ("finance", "finance", "Finance"),
    "investment": ("investment", "investment", "Investment"),
    "marketing_campaign": ("marketing_campaign", "marketing-campaign", "Marketing and Campaign"),
    "other_party": ("otherparty", "other-party", "Other Party"),
    "corporate_governance": (
        "corp_govern_risk_legal",
        "corp-gov-risk-legal",
        "Corporate Governance, Risk and Legal",
    ),
    "employee": ("employee", "employee", "Employee"),
    "sustainability": ("sustainability", "sustainability", "Sustainability"),
    "shared_reference_geography": (
        "shared_ref_geography",
        "shr-ref-geo",
        "Shared Reference and Geography",
    ),
    "technology_security": ("technology_security", "technology-security", "Technology and Security"),
}

# Table-level CSV column -> governed tag key, in output order.
TABLE_TAGS = {
    "aal_business_domain": "aal_business_domain",
    "aal_quality_tier": "aal_quality_tier",
    "data_classification": "data_classification",
    "pii_present": "pii_present",
    "aal_backup_policy": "aal_backup_policy",
    "cif_flag": "cif_flag",
    "data_availability": "data_availability",
    "data_integrity": "data_integrity",
    "data_residency": "data_residency",
    "regulatory_scope": "regulatory_scope",
    "retention_class": "retention_class",
}
COLUMN_TAGS = {"aal_pii_category": "aal_pii_category"}
INFORMATIONAL_COLUMNS = ("table_status", "column_status", "data_owner", "cost_center")
KEY_COLUMNS = ("table_schema", "table_name", "column_name")
# Empty values are omitted rather than tagged (unverified tables have no domain).
OPTIONAL_TAGS = {"aal_business_domain"}
# Column tag values that are not assigned; columns left without tags are omitted.
UNASSIGNED_COLUMN_VALUES = {"aal_pii_category": "none"}
READER_TIERS = {"silver", "gold"}
VERIFIED = "verified"


@dataclass
class Table:
    tags: dict[str, str]
    status: str
    columns: list[tuple[str, dict[str, str], str]] = field(default_factory=list)
    column_names: set[str] = field(default_factory=set)

    @property
    def domain(self) -> str | None:
        return self.tags.get("aal_business_domain")

    @property
    def tier(self) -> str:
        return self.tags["aal_quality_tier"]


def load_allowed_values() -> dict[str, set[str] | None]:
    """Governed tag key -> allowed values (None for free-text tags)."""
    allowed: dict[str, set[str] | None] = {}
    for path in sorted(GOVERNED_TAGS_DIR.glob("*.y*ml")):
        tags = (yaml.safe_load(path.read_text(encoding="utf-8")) or {}).get("resources", {})
        for key, spec in (tags.get("governed_tags") or {}).items():
            values = (spec or {}).get("allowed_values")
            allowed[key] = {str(v) for v in values} if values else None
    return allowed


def _tags(
    row: dict[str, str], columns: dict[str, str], allowed: dict[str, set[str] | None], where: str
) -> dict[str, str]:
    tags = {}
    for column, key in columns.items():
        value = row[column].strip()
        if not value and column in OPTIONAL_TAGS:
            continue
        if key not in allowed:
            raise SystemExit(f"{where}: {key} is not a governed tag in {GOVERNED_TAGS_DIR}")
        if not value or (allowed[key] is not None and value not in allowed[key]):
            raise SystemExit(f"{where}: {key}={value!r} is not an allowed value")
        tags[key] = value
    return tags


def load_mapping(csv_path: Path, *additional_csv_paths: Path) -> dict[str, dict[str, Table]]:
    """Return schema -> table -> Table (tags, status and tagged columns)."""
    allowed = load_allowed_values()
    mapping: dict[str, dict[str, Table]] = defaultdict(dict)
    for path in (csv_path, *additional_csv_paths):
        with path.open(encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            expected = {*KEY_COLUMNS, *INFORMATIONAL_COLUMNS, *TABLE_TAGS, *COLUMN_TAGS}
            if set(reader.fieldnames or ()) != expected:
                raise SystemExit(
                    f"{path.name}: unexpected columns {sorted(set(reader.fieldnames or ()) ^ expected)}"
                )
            for line, row in enumerate(reader, start=2):
                schema, name, column = (row[k].strip().lower() for k in KEY_COLUMNS)
                where = f"{path.name}:{line} ({schema}.{name}.{column})"
                if not (schema and name and column):
                    raise SystemExit(f"{where}: missing schema, table or column name")
                table_tags = _tags(row, TABLE_TAGS, allowed, where)
                table = mapping[schema].setdefault(name, Table(table_tags, row["table_status"].strip()))
                if table.tags != table_tags:
                    raise SystemExit(f"{where}: table-level tags differ from earlier rows of the table")
                if table.domain is not None and table.domain not in DOMAINS:
                    raise SystemExit(f"{where}: no reader groups for domain {table.domain!r}")
                if table.domain is not None and table.tier not in READER_TIERS:
                    raise SystemExit(f"{where}: no reader groups for quality tier {table.tier!r}")
                if column in table.column_names:
                    raise SystemExit(f"{where}: duplicate column")
                table.column_names.add(column)
                column_tags = {
                    key: value
                    for key, value in _tags(row, COLUMN_TAGS, allowed, where).items()
                    if UNASSIGNED_COLUMN_VALUES.get(key) != value
                }
                if column_tags:
                    table.columns.append((column, column_tags, row["column_status"].strip()))
    return mapping


def _scalar(value: str) -> str:
    return yaml.safe_dump(value, default_flow_style=True, width=1000).strip().removesuffix("...").strip()


def _flow(values: dict[str, str]) -> str:
    return "{" + ", ".join(f"{key}: {_scalar(value)}" for key, value in values.items()) + "}"


def _vars(domain: str, tier: str) -> str:
    slug, grp_slug, name = DOMAINS[domain]
    return (
        f"{{env: '${{env}}', domain_slug: {slug}, domain_grp_slug: {grp_slug}, "
        f"domain_name: {_scalar(name)}, quality_tier: {tier}}}"
    )


def has_readers(tables: dict[str, Table]) -> bool:
    return any(t.domain for t in tables.values())


def render_schema(schema: str, tables: dict[str, Table]) -> str:
    readers = sorted(
        {(t.domain, t.tier) for t in tables.values() if t.domain},
        key=lambda dt: (DOMAINS[dt[0]][0], dt[1]),
    )
    # env is only consumed by reader grants; schemas without readers must not declare it.
    env_var = "env:, " if readers else ""
    verified = sum(t.status == VERIFIED for t in tables.values())
    lines = [
        "# Generated by scripts/generate_idp_reader_policies.py — do not edit.",
        f"# {len(tables)} tables ({verified} verified); readers by aal_business_domain + aal_quality_tier.",
        "definitions:",
        "  schemas:",
        f"    idp|{schema}:",
        "      $ref: $defs/schemas/idp|source_schema",
        f"      $vars: {{{env_var}schema_prefix:, schema_name: {schema}}}",
    ]
    if readers:
        lines.append("      policies:")
        for domain, tier in readers:
            # Explicit name (same as the template's) keeps multiple readers distinct in the override.
            lines.append("        - $ref: $defs/policies/grants|idp|schema_reader")
            lines.append(f"          name: grant_${{env}}_{DOMAINS[domain][0]}_{tier}_reader_use_schema")
            lines.append(f"          $vars: {_vars(domain, tier)}")
    lines.append("      tables:")
    for name in sorted(tables):
        table = tables[name]
        comment = "" if table.status == VERIFIED else f"  # {table.status}"
        lines.append(f"        - name: {_scalar(name)}{comment}")
        lines.append(f"          tags: {_flow(table.tags)}")
        if table.domain:
            lines.append("          policies:")
            lines.append("            - $ref: $defs/policies/grants|idp|table_reader")
            lines.append(f"              $vars: {_vars(table.domain, table.tier)}")
        if table.columns:
            lines.append("          columns:")
        for column, tags, status in sorted(table.columns):
            comment = "" if status == VERIFIED else f"  # {status}"
            lines.append(f"            - {{name: {_scalar(column)}, tags: {_flow(tags)}}}{comment}")
    return "\n".join(lines) + "\n"


def update_catalog(schemas: dict[str, bool]) -> None:
    """Rewrite the generated block for schema -> whether it has reader grants."""
    text = CATALOG_FILE.read_text(encoding="utf-8")
    lines = text.splitlines()
    try:
        start, end = lines.index(BEGIN_MARKER), lines.index(END_MARKER)
    except ValueError:
        raise SystemExit(f"Markers not found in {CATALOG_FILE.relative_to(REPO_ROOT)}")
    block = []
    for schema, readers in sorted(schemas.items()):
        env_var = "env: '${env}', " if readers else ""
        block.append(f"        - $ref: $defs/schemas/idp|{schema}")
        block.append(f"          $vars: {{{env_var}schema_prefix: '${{schema_prefix}}'}}")
    CATALOG_FILE.write_text(
        "\n".join(lines[: start + 1] + block + lines[end:]) + "\n", encoding="utf-8", newline="\n"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--csv", type=Path, action="append",
        help="Replace the default inputs with a complete set of CSVs; repeat for each file.",
    )
    parser.add_argument(
        "--allow-schema-removal", action="store_true",
        help="Allow custom --csv inputs to remove existing generated schemas.",
    )
    args = parser.parse_args()

    mapping = load_mapping(*(args.csv or DEFAULT_CSVS))
    SCHEMAS_DIR.mkdir(parents=True, exist_ok=True)
    outputs = {
        SCHEMAS_DIR / f"{schema}.yml": render_schema(schema, mapping[schema]) for schema in mapping
    }

    obsolete = sorted(set(SCHEMAS_DIR.glob("*.yml")) - set(outputs))
    if args.csv and obsolete and not args.allow_schema_removal:
        raise SystemExit(
            f"Custom CSV inputs omit {len(obsolete)} existing schemas; provide the complete "
            "mapping or pass --allow-schema-removal to delete them."
        )
    for path in obsolete:
        path.unlink()
        print(f"removed {path.relative_to(REPO_ROOT)}")
    for path, content in sorted(outputs.items()):
        path.write_text(content, encoding="utf-8", newline="\n")
    update_catalog({schema: has_readers(tables) for schema, tables in mapping.items()})

    tables = [t for schema in mapping.values() for t in schema.values()]
    print(
        f"{len(outputs)} schema files, {len(tables)} tables "
        f"({sum(t.status == VERIFIED for t in tables)} verified), "
        f"{sum(len(t.columns) for t in tables)} tagged columns, "
        f"{sum(t.domain is not None for t in tables)} table reader grants"
    )


if __name__ == "__main__":
    main()
