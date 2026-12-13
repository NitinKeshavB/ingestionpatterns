# Declarative ABAC framework

Grants, ABAC policies, UDFs and tags in this repository are deployed with **Declarative ABAC**
(`abac` CLI).

| | |
| --- | --- |
| Public repository | [databricks-solutions/uc-declarative-abac](https://github.com/databricks-solutions/uc-declarative-abac) |
| Public documentation | [uc-declarative-abac.readthedocs.io](https://uc-declarative-abac.readthedocs.io/) |
| Workflow install ref | Release [`v0.17.1`](https://github.com/databricks-solutions/uc-declarative-abac/releases/tag/v0.17.1), configured by the [shared setup action](../.github/actions/setup-uc-abac/action.yml); noted in [abac.yml](../abac.yml) |
| Local validation | Follow the install command in [deployment.md](deployment.md#local-validation) |

## How it works

```mermaid
flowchart LR
    Y["YAML configs<br/>definitions + resources"] --> L["1 · Load<br/>resolve $ref / $vars"]
    L --> V["2 · Validate<br/>(abac validate, offline)"]
    V --> C["3 · Compile<br/>desired state"]
    UC[("Unity Catalog<br/>+ account")] --> F["4 · Fetch<br/>actual state"]
    C --> D["5 · Diff<br/>resolve principals"]
    F --> D
    D --> E["6 · Execute<br/>SQL / SDK within scopes<br/>(--dry-run logs only)"]
    E --> UC
```

1. **Load** – all YAML under `--config-dir` is discovered; `$ref`, `$vars` and overrides are
   resolved into one model.
2. **Validate** – the model is validated. `abac validate` stops here; no credentials needed.
3. **Compile** – desired state per domain (governed tags, tags, securables, privileges, policies,
   groups).
4. **Fetch** – current state from UC, the account identity API and system tables
   (`system.access.principals_latest`, `system.information_schema.abac_policy_definitions`, …).
5. **Diff** – principals are resolved on both sides; changes are computed.
6. **Execute** – SQL via the Statement Execution API on `warehouse_id`, SDK calls for account
   objects. Only within the **feature scopes** passed on the CLI.

## Definitions vs resources

| | Definitions ([configs/definitions/](../configs/definitions/)) | Resources ([configs/resources/](../configs/resources/)) |
| --- | --- | --- |
| Purpose | Environment-agnostic templates | Concrete instances per environment |
| Contents | catalogs, schemas, functions, groups, policies | catalogs per env, governed tags, groups |
| Variables | declared under `$vars` | supplied via `$ref` + `$vars` |

```yaml
# configs/resources/catalogs/dev/aal_dev_default.yaml
resources:
  catalogs:
    aal_dev_default:
      schemas:
        - $ref: $defs/schemas/default|source_system_layer
          $vars: {source_system: timclaims, layer: raw, quality_tier: raw}
```

Repository rules:

- Use `$ref` (singular); forward variables explicitly (`env: '${env}'`).
- **Every definition must be referenced** by the resources of each validated environment –
  unreferenced definitions are a hard `validate` error. Disable unused definitions by commenting
  them out, or keep env-only definitions in the env resource folder.
- Grant policies require an explicit `name`.
- Policy `to:` is a list of group names (no `$ref`).
- `volumes` under a schema is a list.

## What the engine manages and how

From [deployment semantics](https://uc-declarative-abac.readthedocs.io/en/latest/deploying/deployment-semantics.html):

| Category | Behaviour |
| --- | --- |
| UC objects (schemas, tables, volumes, functions, comments) | Additive only – never deleted. Created only within `--securable-creation-scopes`; **functions are always engine-managed** regardless of scope. |
| Tag assignments | `--tag-assignment-scopes` adds / updates; `--tag-management-scopes` also removes. |
| Grants from grant policies | `GRANT` and `REVOKE` within `--privilege-management-scopes`. |
| Mask / filter policies | Created / updated; deleted only within `--policy-deletion-scopes`. |
| Governed tags | Created / updated; deleted only within `--governed-tag-deletion-scopes`. |
| Groups | Ignored unless `--group-*-scopes` are set (membership is GIAM-owned here). |

> **Drift:** inside the scopes, YAML is the only source of truth for tags and grants. Manual
> changes (UI / SQL) are reverted on the next run.

## Feature scopes

Every mutating feature is off unless a scope is passed. Securable scopes match dotted names with
downward inheritance:

| Pattern | Matches |
| --- | --- |
| `aal_dev_core` | the catalog **and** its whole subtree |
| `aal_dev_core.*` | everything below the catalog, **not** the catalog node |
| `aal_dev_core.finance_gold` | that schema and its subtree |
| `aal_dev_core.finance*` | schemas starting with `finance` |

This repository always uses `<catalog>.*` for privileges and tags, because the deployer has no
`MANAGE` on catalogs ([permissions-model.md](permissions-model.md#5-implications-for-this-repository)).
Scopes only narrow the catalogs declared in config – `*` never reaches undeclared catalogs.

Reference: [Feature scopes](https://uc-declarative-abac.readthedocs.io/en/latest/deploying/feature-scopes.html).

## Settings

- [abac.yml](../abac.yml) – defaults (`config_dir`).
- `settings/<github-environment>/common.yml` – shared `warehouse_id`, snapshot `target_schema`
  (`<core-catalog>.platform_governance`, or the default catalog for `prod-analytics`) and
  runtime settings, including `exclude_tables: governed_tag_assigners,group_assumers` for dumps. All use
  `per_catalog_information_schema: true` (each managed catalog's own
  `information_schema`); a `<catalog>.information_schema` only describes that catalog, so the
  deprecated `system_catalog` pointing at a proxy catalog returns an empty state.
- `settings/<github-environment>/<catalog>.yml` – concrete `catalog_name` and lifecycle scopes.
  Enabled scopes must be `<catalog-name>.*` or narrower descendant patterns with the same prefix.
  Empty strings disable individual features.
- [uc_abac_config.py](../scripts/uc_abac_config.py) merges both settings files and stages only the
  selected catalog plus shared dependencies. The engine receives this isolated configuration and
  the generated settings file; settings alone do not limit which catalogs are loaded.
  Core / IDP catalog mask and filter entries are **repository-level catalog-wide intent**:
  the staging utility resolves references, copies those policies to every schema and removes
  the catalog attachments. Deploy only the staged resources, not the source YAML directly.
  `--discover-schemas` adds live undeclared schemas (excluding `information_schema`) before
  expansion; preview and deployment enable it, offline validation does not. New schemas are
  covered on the next run. Default catalogs and catalog-attached grant policies are unchanged.
  Both catalogs reference the environment's core governance UDFs by fully qualified name,
  without adding the core catalog to an IDP deployment.
- Precedence: defaults < settings file < `ABAC_*` env vars < CLI flags.
- Global options go **before** the subcommand: `abac --settings-file <generated-settings.yml> validate …`.
- v0.17.0 renames the Python package to `abac`. Do not mix `ABAC_*` and legacy `UC_ABAC_*`
  runtime variables. The upstream repository and distribution are still named `uc-declarative-abac`.

## Upgrading the framework

1. Read the public [release notes](https://github.com/databricks-solutions/uc-declarative-abac/releases)
   and the deprecations page in the [docs](https://uc-declarative-abac.readthedocs.io/) for renamed
   flags, schema changes and changed defaults.
2. Update the install ref in the [shared setup action](../.github/actions/setup-uc-abac/action.yml)
   and local setup instructions in [deployment.md](deployment.md#local-validation) together.
3. Update the framework ref note in [abac.yml](../abac.yml).
4. Validate every environment locally ([deployment.md](deployment.md#local-validation)).
5. Run each deploy workflow with `dry_run: true`; check for unexpected `REVOKE`, tag removals or
   policy deletions.
6. Roll out dev → test / uat → preprod → prod.
