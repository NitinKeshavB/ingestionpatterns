# How grant policies work

## Framework grant policies are not native ABAC

Grant policies (`type: grant`) in this repository are **not** Databricks'
[native ABAC GRANT policies](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/abac/grant-policies),
which UC evaluates itself. They are a uc-declarative-abac construct, **compiled into ordinary
`GRANT` / `REVOKE` statements at deploy time** – dynamic, but not real ABAC.

| | Framework grant policy (this repo) | Native ABAC GRANT policy | Native row filter / column mask |
| --- | --- | --- | --- |
| Evaluated | at deploy time by the engine | at query time by UC | at query time by UC |
| Result in UC | plain privileges (`SHOW GRANTS`) | policy object | policy object |
| New / retagged object | covered after the **next run** | immediately | immediately |
| Used here for | schema roles, traverse, platform compute | – | PII masks, classification filters |

## Lifecycle

```mermaid
sequenceDiagram
    participant Y as YAML (grant policy)
    participant E as Declarative ABAC engine
    participant UC as Unity Catalog
    Y->>E: policy attached to catalog / schema (+ optional tag match)
    E->>UC: read tags and current grants
    E->>E: match securables, expand privileges, resolve groups
    E->>UC: GRANT missing / REVOKE extra (within --privilege-management-scopes)
    Note over UC: plain privileges, inherited by children
```

1. The policy is attached to a securable in YAML: the contributor to the schema (tier templates in
   [domain_tier_schemas.yml](../configs/definitions/catalogs/core/schemas/domain/domain_tier_schemas.yml)),
   and the schema-driven silver-/gold-reader to the schema (same templates), the tag-driven
   silver-/gold-reader to the catalog ([aal_core.yml](../configs/definitions/catalogs/aal_core.yml);
   disabled pending tag-driven rollout).
   A tagless policy grants on the securable it is attached to; a tag-matching policy grants on
   every securable **within** it whose **own** tags match (`has_tags` = AND, `'*'` = any value).
2. On each run the engine decides which securables match. For securables whose tags it manages in
   the same run it uses the tags declared in YAML; elsewhere the tags deployed in UC.
3. It diffs desired vs actual grants and issues `GRANT` / `REVOKE` within
   `--privilege-management-scopes`.

## Consequences

- **Run on a schedule** as well as on change: new or re-tagged objects only receive grants on the
  next run, and grant `expiry_date` only takes effect when the engine runs.
- Grants land on the matched **schema** and are inherited by all current and future objects in it.
- `USE CATALOG` / `USE SCHEMA` cascade to the matched object's parents only within the policy's
  attachment. The readers use `use_schema` (not `use`), so they emit no `USE CATALOG`; the
  catalog-attached traverse policies (`grants|domain|traverse`, `grants|platform|compute_traverse`)
  are outside the `<catalog>.*` scope and are delivered through self-service instead.
- Applying a grant needs `MANAGE` or ownership on the schema –
  see [permissions-model.md](permissions-model.md).

### Schema management

The [IDP](../configs/definitions/catalogs/aal_idp.yml) and core catalog definitions and the
dev, test, UAT and preprod default catalogs
attach `grants|platform|all_schemas_manage`. Its tagless `for: schema` grants `MANAGE` to
the environment's `schema_managers` on **every** existing schema, including undeclared and
later-created schemas on the next run; it grants nothing on the catalog itself. An empty
manager list adds no grants. On core and IDP schemas using the existing
`grants|platform|schema_manage` policy, that policy also grants `ALL PRIVILEGES` and
`READ METADATA`. This relies on tagless descendant grant policy support in Declarative ABAC
`v0.17.0`; see the public
[framework repository](https://github.com/databricks-solutions/uc-declarative-abac) and
[documentation](https://uc-declarative-abac.readthedocs.io/).

The newly enabled dev and test default settings turn on privilege management only. Review
their dry runs before deployment: grants absent from the desired configuration may be revoked.
No prod-default default catalog is configured in this repository.

### Core source-system schemas

The `core|with_source_systems` catalog template adds `abs`, `cm`, `pic` and `pol`
schemas in dev, test, UAT, preprod and prod. Each source has
`<source>_bronze`, `<source>_raw` and `<source>_quarantine`, defined by
[source_system_schemas.yml](../configs/definitions/catalogs/core/schemas/source/source_system_schemas.yml).
Schemas carry `aal_source_system=<source>` and `aal_quality_tier=bronze` for bronze,
or `raw` for raw and quarantine (there is no quarantine quality-tier value).

Every source schema attaches the existing finance `contributor-read` and platform
`schema_manage` policies, plus
[grant_source_system_ingress.yml](../configs/definitions/policies/grants/grant_source_system_ingress.yml).
The latter grants `ALL PRIVILEGES` to the environment's ingress service principal,
inherited by schema contents; it does not grant ownership or `MANAGE`. The ingress
group receives no additional access. Catalog traversal is declared by the domain
traverse policy for finance and the compute principal list for ingress; it must
be deployed through self-service because catalog grants are outside this repo's
deployment scopes.

The governed `aal_source_system` tag and its four allowed abbreviations must exist,
and the deployer needs `ASSIGN` on it. Governed tags are managed in platform-services,
not deployed here. Dev schema creation remains disabled in its existing settings:
missing schemas must be provisioned first or creation explicitly enabled.

**Self-service prerequisite:** the checked-in snapshots are stale: finance
contributor entries are absent for dev, test, UAT and preprod, and exact configured
ingress display-name entries are absent for UAT, preprod and prod (the UAT snapshot
lists an application ID instead). Verify identity equivalence and synchronize
`USE_CATALOG` / `BROWSE` in self-service before relying on source access.
`python scripts/generate_self_service_permissions.py --check` reports stale or
missing snapshots. Regenerate and review the affected catalog files before
synchronizing them with self-service.

### IDP schemas, tags and readers

The IDP schema definitions under
[catalogs/idp/schemas/](../configs/definitions/catalogs/idp/schemas/) and the generated
`schemas:` block of [aal_idp.yml](../configs/definitions/catalogs/aal_idp.yml) are generated
from the tracked [hub](../scripts/data/idp_domain_tagging_hub.csv) and
[mart](../scripts/data/idp_domain_tagging_mart.csv) mappings (one row per column).
The hub file contains schemas with the `_hub` layer, such as `gi_hub_agent` and `wc_hub`;
the mart file contains `_mrt` schemas, including `pld_mrt` and `wc_mrt`. Do not edit the
generated files; update the appropriate CSV and run:

```bash
python scripts/generate_idp_reader_policies.py
```

The generator loads both files and validates duplicates across them before writing. To supply
alternative inputs, repeat `--csv` for every file in the complete mapping. This replaces both
default inputs. If custom inputs omit existing generated schemas, the generator stops before
writing; pass `--allow-schema-removal` only when intentionally removing them. The default run
continues to remove schemas deleted from both source files.

The mappings exclude the identified test and backup tables. Removing their metadata does not
delete the tables in Databricks. `pld_mrt_arm` no longer has a generated schema definition
because its only mapped table was a test. If the schema still exists, live discovery includes it
for schema-level ABAC, and `all_schemas_manage` still grants `MANAGE`, but the schema-specific
`schema_manage` policy is no longer declared. Review the dry run for affected tags and grants.

- **Table tags:** every table receives `aal_business_domain`, `aal_quality_tier`,
  `data_classification`, `pii_present` and the governance-information tags. Central
  `cif_flag`, `data_availability`, `data_integrity`, `data_residency`, `regulatory_scope` and `retention_class` use their unprefixed CSV names
  as governed-tag keys. Custom keys such as `aal_backup_policy` retain their prefix.
  An empty `aal_business_domain` is omitted.
- **Column tags:** columns receive `aal_pii_category`, except `none`, which is not assigned;
  those columns are left out of the generated YAML. Core / IDP schema-level ABAC policies
  use these column tags; see [access-resolution.md](access-resolution.md).
- **Readers:** a table with an `aal_business_domain` gets `grants|idp|table_reader` (`read`)
  for `OE-AAL-ADPDBX-<env>-<domain>-<aal_quality_tier>-reader`; its schema gets one
  `grants|idp|schema_reader` (`USE SCHEMA`) per domain and tier.
- **Verification status:** `table_status` and `column_status` are information only. They track
  review progress and appear as `# unverified` comments in the generated YAML; they do not
  change tags or grants.
- **Data owner and cost center:** the CSV `data_owner` and `cost_center` columns are retained
  as non-deployed metadata. No `data_owner` or `cost_center` tag is assigned, even for populated
  values, because the governed tags do not support free-text values. They are not checked
  against governed-tag values.

The generator fails on values outside the governed tag `allowed_values` in
[configs/resources/governed_tags/](../configs/resources/governed_tags/), on table-level tags
that differ between rows of one table, and on domains or tiers without reader groups. The
deployer needs `ASSIGN` on every applied governed tag; see
[provisioning-order.md](provisioning-order.md). Verify the central tags, allowed values and
deployer `ASSIGN` in platform-services before deployment; the local reference is not authoritative.
When tag management is enabled, preview the removal of old `aal_` assignments alongside the
new unprefixed assignments before applying.
Also review removal of any existing `data_owner` and `cost_center` assignments; this repository
no longer emits them.

## Abstract privileges

| Abstract | UC privileges |
| --- | --- |
| `read` | `SELECT`, `EXECUTE`, `READ VOLUME` |
| `write` | `MODIFY`, `REFRESH`, `WRITE VOLUME` |
| `create` | `CREATE TABLE`, `CREATE FUNCTION`, `CREATE MATERIALIZED VIEW`, `CREATE MODEL`, `CREATE MODEL VERSION`, `CREATE VOLUME` (`CREATE SCHEMA` dropped at schema level) |

## Example

[grant_domain_roles.yml](../configs/definitions/policies/grants/grant_domain_roles.yml):

```yaml
grants|domain|contributor:
  $vars: {env:, domain_slug:, domain_grp_slug:, quality_tier:}
  name: grant_${env}_${domain_slug}_contributor_${quality_tier}
  type: grant
  privileges: [use_schema, read, write, create]
  to:
    - OE-AAL-ADPDBX-${env}-${domain_grp_slug}-contributor

grants|domain|reader:                  # schema-driven, attached to <domain>_<tier>
  $vars: {env:, domain_slug:, domain_grp_slug:, domain_name:, quality_tier:}
  name: grant_${env}_${domain_slug}_${quality_tier}_reader
  type: grant
  privileges: [use_schema, read]
  to:
    - OE-AAL-ADPDBX-${env}-${domain_grp_slug}-${quality_tier}-reader

grants|domain_tagged|silver_reader:    # tag-driven, attached to the catalog (disabled)
  $vars: {env:, domain_slug:, domain_grp_slug:, domain_value:, domain_name:}
  name: grant_${env}_${domain_slug}_silver_reader_tagged
  type: grant
  has_tags:
    aal_quality_tier: silver
    aal_business_domain: '${domain_value}'
  privileges: [use_schema, read]
  to:
    - OE-AAL-ADPDBX-${env}-${domain_grp_slug}-silver-reader
```

## Policies in this repository

| File | Policies | Attached to |
| --- | --- | --- |
| [grant_domain_roles.yml](../configs/definitions/policies/grants/grant_domain_roles.yml) | contributor | `<domain>_silver` / `<domain>_gold` (schema name) |
| [grant_domain_roles.yml](../configs/definitions/policies/grants/grant_domain_roles.yml) | reader (silver / gold) | `<domain>_silver` / `<domain>_gold` (schema name) |
| [grant_domain_roles.yml](../configs/definitions/policies/grants/grant_domain_roles.yml) | domain_tagged silver_reader, gold_reader | core catalog; match `aal_quality_tier` + `aal_business_domain=<value>` – disabled pending tag-driven rollout |
| [grant_domain_traverse.yml](../configs/definitions/policies/grants/grant_domain_traverse.yml) | traverse (`USE CATALOG`) | core catalog – out of scope, via self-service |
| [grant_platform_compute.yml](../configs/definitions/policies/grants/grant_platform_compute.yml) | compute_users, compute_volume_reader, compute_traverse | `platform_compute` / core catalog |
| [grant_source_system_contributor.yml](../configs/definitions/policies/grants/grant_source_system_contributor.yml) | source-system contributor, de_reader | disabled |

The dev, test, UAT and prod core catalog resources supply environment-specific compute
principals, including the ingress group and platform-ingress service principal. They share
one YAML principal list across `compute_users` (`USE SCHEMA`), `compute_volume_reader`
(`READ VOLUME`) and `compute_traverse` (catalog access via generated self-service files).
Dev uses the service principal application ID; test, UAT and prod use quoted display names
with one trailing space, which is part of each identity's name.
