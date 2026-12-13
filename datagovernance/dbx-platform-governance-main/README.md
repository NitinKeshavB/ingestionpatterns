# dbx-platform-governance

Declarative Unity Catalog (UC) governance for the AAL Databricks platform: **grants, ABAC policies,
ABAC UDFs and tag assignments for objects below the catalog level** (schemas, tables, volumes,
functions).

> **Why below catalog only?** The deployer has no `MANAGE` on the catalogs, and `ALL PRIVILEGES`
> does not include `MANAGE`. Catalog-level permissions (`USE CATALOG`, `BROWSE`, ownership) are
> managed in the self-service repositories. See the [permissions model](docs/permissions-model.md).

Detailed documentation: [docs/](docs/README.md).

## Ownership boundaries

| Concern | Managed in |
| --- | --- |
| Identity sync (Entra ID / GIAM groups, SPs), compute provisioning and compute permissions | [data-platforms/dbx-platform-iac](https://github.developer.allianz.io/data-platforms/dbx-platform-iac) |
| Catalogs and catalog-level permissions | self-service: [adp-databricks-customer/aal](https://github.developer.allianz.io/adp-databricks-customer/aal), [adp-databricks-customer/aal2](https://github.developer.allianz.io/adp-databricks-customer/aal2) |
| Governed tags (keys, allowed values) and `ASSIGN` on them | self-service platform-services: [aal `config/aal/platform-services/100-governed-tags.yaml`](https://github.developer.allianz.io/adp-databricks-customer/aal/blob/main/config/aal/platform-services/100-governed-tags.yaml) |
| Grants and ABAC policies below catalog level, ABAC UDFs, tag assignments | **this repository** |

[self-service/](self-service/) holds **generated** catalog-level files (`USE CATALOG` + `BROWSE`) for
every group granted something inside a catalog here.

## Environments

Six environments (`dev`, `test-default`, `uat-default`, `preprod-default`,
`prod-default`, `prod-analytics`) across the `aal` and `aal2` self-service repositories.
→ [docs/environments.md](docs/environments.md)

## What is managed here

| Object | Location |
| --- | --- |
| ABAC UDFs (`platform_governance`) | [configs/definitions/functions/](configs/definitions/functions/) |
| Column mask policies (native ABAC) | [configs/definitions/policies/masks/](configs/definitions/policies/masks/) |
| Row filter policies (native ABAC) | [configs/definitions/policies/filters/](configs/definitions/policies/filters/) |
| Grant policies (compiled to `GRANT` / `REVOKE`) | [configs/definitions/policies/grants/](configs/definitions/policies/grants/) |
| Tag assignments | [configs/resources/catalogs/](configs/resources/catalogs/) |

Governed tags cannot be created from this repository (or by workspace admins). Platform-services
keys are snake_case: custom tags get the `aal_` prefix (e.g. `aal_quality_tier`), while central
tags retain their unprefixed names (e.g. `data_integrity`). The deployer needs `ASSIGN` on every
tag it stamps.
[configs/resources/governed_tags/](configs/resources/governed_tags/) is a reference copy only and is
not deployed.
→ [docs/provisioning-order.md](docs/provisioning-order.md#governed-tags-and-assign)

Inside the deploy scopes, YAML is the only source of truth: manual grants and tags are reverted on
the next run.

## Permissions model

Reading data needs `USE CATALOG` + `USE SCHEMA` + `SELECT`. Granting, attaching or even **seeing**
ABAC policies needs `MANAGE` or ownership – `ALL PRIVILEGES` excludes `MANAGE` and `READ METADATA`,
and `MANAGE ACCESS CONTROL` can only be denied, never granted.
→ [docs/permissions-model.md](docs/permissions-model.md)

## How access is resolved

Three gates: catalog traverse (self-service) → coarse grant (this repo; contributor and
silver-/gold-reader by schema name, plus tag-driven readers on `aal_quality_tier` + `aal_business_domain=<value>`,
disabled pending tag-driven rollout) → ABAC row
filters and column masks by governed tags, which only narrow. The environment-wide
`OE-AAL-ADPDBX-<env>-contributor` parent group and the environment's automation-wsadmin group
are exempt across core and IDP. Human users-wsadmin groups are also exempt from row filters,
but not column masks.
→ [docs/access-resolution.md](docs/access-resolution.md), [docs/access-roles.md](docs/access-roles.md)

## Request access

Core business-domain silver/gold schemas publish a GIAM reader-group link through
`rfa_destinations` object metadata:

```text
https://lrp.giam.allianz/en/?search=OE-AAL-ADPDBX-${env}-${domain_grp_slug}-${quality_tier}-reader
```

For example: [production Billing and Payments gold-reader](https://lrp.giam.allianz/en/?search=OE-AAL-ADPDBX-prod-billing-payments-gold-reader).
The shared schema template supplies the environment, hyphenated GIAM domain slug and layer.
Only tier-reader groups are advertised: they are the data consumers subject to UC ABAC.
Contributors are known upfront and managed through domain boundaries, not this request path.
This configures core domain schemas only, not catalog-wide, IDP or table-specific destinations.
Deploy with the schema's `securable_modification_scopes` enabled; no tag-based RFA matching is used.

## Resource limits

UC limits on policies (100 per catalog / schema, 10,000 per metastore), principals per policy (20),
groups (5,000 per account), governed tags (1,000 per account) and tags per object (50) are shared
with the other OEs. Without `MANAGE` on the catalog, every mask and filter is attached per schema
(10 × the number of schemas in each core / IDP catalog instead of 10), and every new role suffix adds a GIAM group per
domain and environment.
→ [docs/limits.md](docs/limits.md),
[Azure Databricks resource limits](https://learn.microsoft.com/en-us/azure/databricks/resources/limits)

## Grant policies

Not native ABAC: the engine compiles them into ordinary `GRANT` / `REVOKE` at deploy time, so new
or re-tagged objects are covered only after the next run.
→ [docs/grant-policies.md](docs/grant-policies.md)

## Provisioning order and prerequisites

Identities → compute → catalog + `USE CATALOG` → governed tags + `ASSIGN` (platform-services) → schemas → UDFs → tags → grants →
masks / filters. Groups, catalogs and schemas must exist before deploying from here.
→ [business-facing dependency diagram](docs/governance-dependencies.md),
[docs/provisioning-order.md](docs/provisioning-order.md),
[docs/deployer-permissions.md](docs/deployer-permissions.md)

## Declarative ABAC framework

Deployed with [Declarative ABAC](https://github.com/databricks-solutions/uc-declarative-abac)
release `v0.17.1` (`abac` CLI) and its [public documentation](https://uc-declarative-abac.readthedocs.io/).
The shared setup action pins the release. Load → validate → compile → fetch → diff → execute,
limited by feature scopes.
→ [docs/framework.md](docs/framework.md) (includes upgrade steps)

## Deployment

**For now ABAC deployment is manual** – run `abac` locally against one environment, always with
`--dry-run` first. The ABAC GitHub workflows in [.github/workflows/](.github/workflows/) are **work in
progress** and not yet the supported path. The separate dashboard bundle can be deployed through
[deploy-governance-bundle.yml](.github/workflows/deploy-governance-bundle.yml), with strict validation
and Azure GitHub OIDC; see the [bundle deployment guide](docs/deployment.md#governance-bundle-workflow).
Always stage through [uc_abac_config.py](scripts/uc_abac_config.py): it expands core / IDP
catalog-wide masks and filters into schema attachments, never catalog attachments. Use
`--discover-schemas` for deployment and preview to include existing schemas not declared in YAML
(excluding `information_schema`); omit it for offline validation.
→ [docs/deployment.md](docs/deployment.md)

## Repository layout

```text
AGENTS.md              contributor and coding-agent guidance
CLAUDE.md              Claude guidance (defers to AGENTS.md)
README.md              project overview and ownership boundaries
configs/
  definitions/          reusable catalogs, functions, groups and policy templates
  resources/
    catalogs/<env>/     per-environment catalog instances
    governed_tags/      reference copy of governed tags (not deployed)
settings/
  <env>/
    common.yml           shared warehouse, snapshot schema and runtime settings
    <catalog>.yml        catalog name and lifecycle scopes
scripts/                staging utilities, generators and focused tests
self-service/           generated catalog-level permissions
docs/                   project documentation, including framework guidance
.github/                CI workflows and shared framework setup action
abac.yml                default CLI settings
```
