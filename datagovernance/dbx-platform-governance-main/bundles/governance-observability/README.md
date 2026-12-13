# platform-governance-observability

Standalone platform-governance bundle (not a domain bundle).

## Overview

- **Purpose and data flow:** AI/BI dashboard "Governance - Governed Tag Compliance"
  showing table-level governed tag compliance (required tags per layer, `not_defined`
  placeholders, PII consistency between `pii_present` and `aal_pii_category` column tags,
  curated core `<domain>_<layer>` schema vs `aal_business_domain`), raw table/column tag
  assignments for data-owner review, and ABAC policy coverage (expected row filters and
  column masks on curated schemas). Source is the UNION of the `information_schema` of
  the core, idp and default catalogs of each environment (`core_catalog`,
  `idp_catalog`, `default_catalog` variables in `databricks.yml`).
- **Resources deployed:**
  - dashboard `resources/dashboards/governed_tag_compliance.dashboard.yml` (inline
    definition so `${var.*}` catalog names are interpolated per target);
  - job `resources/jobs/tag_remediation.job.yml` (Databricks source notebook
    `src/tag_remediation.py`), which
    assigns defaults for missing required table tags (`not_defined`; `aal_quality_tier`
    from the schema layer). `dry_run=true` (default) reports only; `dry_run=false`
    applies. Objects the run-as identity cannot MANAGE are flagged and fail the run.
    Output is job output only (a log table is a possible future extension).
  No schemas or other Unity Catalog objects are created.
- **Adding a catalog:** add a `<name>_catalog` variable (default + per-target values)
  and a new block in every UNION CTE of each dashboard dataset; the job takes catalogs
  from its `catalogs` parameter.
- **Changing required tags:** update the `rules` CTE in the dashboard and
  `REQUIRED_TAGS` in `src/tag_remediation.py` together.
- **Attribution:** every dashboard query sets SQL query tags `aal_application`,
  `aal_team`, `aal_project` (bundle variables), visible in
  `system.query.history.query_tags`.
- **Compute:** SQL warehouse `core-job-serverless`, looked up by name.

See [BUNDLE.md](BUNDLE.md) for generated bundle configuration and local commands.

## Promotion prerequisites

Record prerequisites that must be provisioned outside this repository before
deployment or execution. Repeat them for every applicable workspace and
environment, and distinguish the deployer from the workload's `run_as` identity.
Do not include credential values.

- **Identity and CI:** the manual
  [deploy-governance-bundle.yml](../../.github/workflows/deploy-governance-bundle.yml) workflow
  uses `adp-runner-small` and Azure GitHub OIDC. Configure the GitHub environments, workspace
  host variable, Entra identity secrets and federation described in the
  [deployment guide](../../docs/deployment.md#governance-bundle-workflow).
  Strict bundle validation must succeed before deployment; there are no workflow approval gates.
- **Unity Catalog and compute:** the `tag_remediation` run-as service principal
  (`tag_remediation_run_as`) needs MANAGE or ownership on the scanned objects and
  ASSIGN on the governed tags; the deployer needs the Service Principal User role on
  it. Dev/sandbox use the configured dev application ID; test, UAT, preprod and prod
  resolve their target-specific service-principal display names through the bundle's
  `service_principal` lookup. TODO: remaining catalog, schema, volume and compute access.
- **Secrets and connectivity:** TODO: secret scopes and READ ACLs, source and
  destination connectivity, and external location permissions.
- **Other dependencies:** TODO: resource owners, self-service requests, and
  environment-specific configuration or verification steps.

Shared targets are deployed through the repository's GitHub workflows. Coordinate
changes to governed bundle settings with the platform team.
