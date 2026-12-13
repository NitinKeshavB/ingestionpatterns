# Resource limits and budget

Source: [Azure Databricks resource limits](https://learn.microsoft.com/en-us/azure/databricks/resources/limits)
(checked 2026-11-10). "Fixed = No" limits can be raised through the Databricks account team.
Account- and metastore-scoped limits are **shared with the other OEs** on the same account /
metastore – our usage is only one share of the budget.

## Limits relevant to this repository

| Resource | Limit | Scope | Fixed | Our usage (per environment unless noted) |
| --- | --- | --- | --- | --- |
| [ABAC policies](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/abac/) | 100 | Catalog | No | see [policy budget](#the-big-concern-policies-per-schema-instead-of-per-catalog) |
| ABAC policies | 100 | Schema | No | 10 per core / IDP schema (7 masks + 3 filters) |
| ABAC policies | 50 | Table | No | 0 (none attached to tables) |
| ABAC policies | 10,000 | Metastore | No | 10 × governed schemas across core / IDP catalogs – shared metastore |
| Principals per policy (`TO` + `EXCEPT`) | 20 | Policy | No | 4 for classified PII masks and row filters; 3 for unclassified PII masks (`account users`, environment contributor, automation wsadmin, plus category viewer or users wsadmin where applicable) |
| [Groups](https://learn.microsoft.com/en-us/azure/databricks/admin/users-groups/groups) | 5,000 (10,000 for accounts created after 2025-11-17) | Account | No | 73 per env token (16 domains × 4 roles + 9 ABAC viewers) → ~292 for dev / test / uat / prod |
| Direct group memberships | 1,500 | Account (per principal) | Yes | |
| Layers of nested groups | 10 | Account | Yes | |
| [Governed tags](https://learn.microsoft.com/en-us/azure/databricks/database-objects/tags) | 1,000 | Account | Yes | 33 (16 domain + 17 others; subdomains out of scope), managed in self-service platform-services |
| Allowed values per governed tag | 500 | Governed tag | Yes | ≤ ~10 |
| Tag assignments | 50 | Securable | Yes | 2 per domain schema; tables carry classification + domain / subdomain + governance tags |
| Column tag assignments | 1,000 | Table (all columns) | No | `aal_pii_category`, `aal_row_scope` per column |
| Privileges | 4,000 | Parent object (catalog, schema) | No | ~17 per domain schema (contributor 13 + reader 4) |
| Privileges | 1,000 | Non-parent object (table, view) | No | only for tables matched by their own tags |
| [Discover domains](https://learn.microsoft.com/en-us/azure/databricks/discover/discover-page) | 300 | Account | Yes | 16 |
| Schemas | 10,000 | Catalog | No | Core: 32 domain + 2 platform; source and live undeclared schemas add to the count |
| Tables / volumes / functions | 10,000 each | Schema | No | |
| Catalogs | 1,000 | Metastore | No | per self-service |

Grant policies of this repo are **not** UC policies: the engine compiles them into plain `GRANT`s
([grant-policies.md](grant-policies.md)), so they consume the *privileges* budget, not the policy
budget. Only masks and row filters count as policies.

## The big concern: policies per schema instead of per catalog

ABAC policies inherit downwards, so the cheapest design attaches each mask / filter **once at the
catalog**. The deployer has no `MANAGE` on the catalog
([permissions-model.md](permissions-model.md)), so every mask and filter is attached **to each
schema** instead. Core and IDP catalog templates declare the intent; staging expands it onto
declared schemas and, with `--discover-schemas`, live undeclared schemas. `information_schema`
is excluded. Let **S** be the number of governed schemas in the selected catalog.

| | Catalog-level attachment | Schema-level attachment (current) |
| --- | --- | --- |
| Policies per core / IDP catalog | 10 | **10 × S** (e.g. 460 for 46 schemas) |
| Policies per schema | 0 (inherited) | 10 of 100 |
| New domain | no new policies | +20 policies |
| New mask / filter | +1 | +S |
| Metastore share | 10 per catalog | Sum of 10 × S over core / IDP catalogs and environments |

Consequences:

- **Per-catalog limit (100).** If it counts every policy inside the catalog, the current design
  (10 × S) exceeds it once S > 10; if it only counts policies attached to the catalog itself, it is
  unused. To be confirmed with Databricks before the next domain or policy is added.
- **Per-schema limit (100).** 10 used today; each new mask category or filter adds one per schema.
- **Metastore limit (10,000).** Shared with the other OEs; schema-level attachment multiplies our
  share by the number of schemas and environments.
- **Principals per policy (20).** The environment contributor parent avoids listing all domain
  contributors. Automation wsadmin, users wsadmin for row filters, and the matching PII viewer
  for classified masks keep each policy at 3–4 principals,
  even though its exemption covers multiple domains.

Ways out (open): `MANAGE` on the catalogs for the deployer, central catalog-level policies via
self-service, or a raised limit.

## GIAM group proliferation

Account groups are shared with the other OEs (limit 5,000, raisable). Every role or viewer suffix
multiplies by **domains × env tokens**:

- 1 new role suffix → +16 groups per env → +64 across dev / test / uat / prod.
- 1 new ABAC viewer entitlement → +1 per env → +4.
- 1 new domain → +4 roles per env → +16.

Rules: no new suffixes without review ([access-roles.md](access-roles.md)); reuse a role
(e.g. quality developer → reader) before minting one; prefer one cross-domain viewer group per
entitlement over per-domain viewers.
