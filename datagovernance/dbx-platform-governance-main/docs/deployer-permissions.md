# Deployer permissions

What the identity running `abac deploy` and the post-deploy `abac dump` needs: the GitHub Actions service principal
(authenticated via GitHub OIDC federated with Entra ID), or a human running the CLI locally.
Sources: the engine's [authentication page](https://uc-declarative-abac.readthedocs.io/en/latest/deploying/authentication.html),
[permissions model concepts](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/access-control/permissions-concepts),
[ABAC policies](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/abac/policies).
Background: [permissions-model.md](permissions-model.md).

The deployer only needs the rows for the features a workflow enables.

## Summary

| Need | Grant | Why |
| --- | --- | --- |
| Workspace | Workspace user; **workspace admin** | Read users / SPs / groups through the account identity API from the workspace. |
| Compute | `CAN USE` on the SQL warehouse (`ABAC_WAREHOUSE_ID`) | Every UC change runs as SQL via the Statement Execution API. |
| System tables | `USE CATALOG` / `USE SCHEMA` / `SELECT` on each managed catalog's `information_schema` (`per_catalog_information_schema` in `settings/<env>/common.yml`) and the system tables `access.principals_latest`, `access.parent_groups_latest`, `information_schema.abac_policy_definitions` | Principal resolution and policy diff. |
| Catalog | `USE CATALOG` | Required to exercise `MANAGE` on schemas. **No `MANAGE` on the catalog** – catalog-level grants stay in self-service. |
| Schemas (discovery, grants, policies) | Visibility of every core / IDP schema and **`MANAGE` or ownership** on each governed schema | Deployment staging lists live schemas, including undeclared ones; `GRANT` / `REVOKE`, `CREATE` / `DROP POLICY`, and **seeing** existing policies in `abac_policy_definitions` need schema authority. `ALL PRIVILEGES` is **not** enough – it excludes `MANAGE` and `READ METADATA`. |
| Tags | `APPLY TAG` (or ownership / `MANAGE`) on the objects, plus **`ASSIGN`** on every governed tag stamped (`aal_*`), granted as an assignee in [platform-services](provisioning-order.md#governed-tags-and-assign) | `SET TAGS` / `UNSET TAGS`. |
| UDFs | `USE CATALOG` on the environment's core catalog; `USE SCHEMA` + `CREATE FUNCTION` on its `platform_governance` (or ownership); `EXECUTE` on `platform_governance.pii_mask`, `classification_filter` (`row_scope_filter` once enabled) | Functions are always engine-managed in core; both core and IDP policies need access to these UDFs. Owning the UDFs covers it. |
| Governance snapshots | `USE CATALOG`, `USE SCHEMA`, `CREATE TABLE` on `<core-catalog>.platform_governance` (default catalog for `prod-analytics`); `MODIFY` on existing snapshot tables | Post-deploy dump refreshes governance tables for every configured catalog in the environment. If the schema is not pre-provisioned, also grant `CREATE SCHEMA` on the destination catalog. |
| Discovery domains (if enabled) | `MANAGE DISCOVERY` | Domain pages. |
| Group membership | not needed | Membership is GIAM-owned; group scopes stay off. |

## Per workflow

| Workflow | Scopes used | Minimum |
| --- | --- | --- |
| [deploy-uc-abac.yml](../.github/workflows/deploy-uc-abac.yml) | scopes from `settings/<env>/<catalog>.yml`, each `<catalog>.*`; full-environment snapshot after deploy | workspace admin, warehouse, system tables, `USE CATALOG`, `MANAGE` on schemas, `ASSIGN` on governed tags, UDF and governance snapshot rows |

Governed tag definitions are not deployed from here, so the deployer needs no governed tag
creator / manager permission.

## What the deployer does not need

- Membership of any `OE-AAL-ADPDBX-*` group – it grants to groups by name.
- `MANAGE` or `ALL PRIVILEGES` on catalogs.
- `SELECT` on business data – tags, grants and policies are metadata operations.
- Account admin, as long as workspace admin and the UC privileges above are in place.

## Notes

- The engine's own docs list **metastore admin** as the simplest way to satisfy all UC
  requirements. This platform deliberately uses the narrower set above.
- Use a dedicated deployer SP, **never** a pipeline / contributor identity: contributors must not
  attach policies ([access-roles.md](access-roles.md)).
- `TODO` – confirm how the deployer receives `MANAGE` on schemas per environment (schema owner
  grant vs self-service).
