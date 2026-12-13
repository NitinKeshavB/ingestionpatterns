# Deployment

> **Status: manual ABAC deployment for now.** The ABAC GitHub workflow structure is work in progress – see
> [GitHub workflows (WIP)](#github-workflows-wip). The separate dashboard bundle has a
> [manual GitHub deployment workflow](#governance-bundle-workflow).

## Governance bundle workflow

Run [deploy-governance-bundle.yml](../.github/workflows/deploy-governance-bundle.yml) with
`workflow_dispatch` to deploy the [governance-observability bundle](../bundles/governance-observability/README.md).
It currently deploys a dashboard; jobs added to the bundle will also be deployed, but not run.
This workflow does not deploy UC grants, tags or ABAC policies.

| GitHub environment | Bundle target |
| --- | --- |
| `dev` | `dev` |
| `test-default` | `test` |
| `uat-default` | `uat` |
| `preprod-default` | `preprod` |
| `prod-default` | `prod` |

`prod-analytics` is commented out until a corresponding bundle target is added.

Each selected GitHub environment must provide variable `DATABRICKS_HOST` matching the bundle
target's workspace host, and secrets `ARM_CLIENT_ID` and `ARM_TENANT_ID`. Configure the Entra
application's federated credential to trust this repository's GitHub OIDC issuer and
`repo:<owner>/<repo>:environment:<environment>` subject, with audience
`api://AzureADTokenExchange`. The deployer needs access to the target workspace, bundle workspace
path, SQL warehouse and dashboard resources.

The workflow runs on `adp-runner-small` with Databricks CLI `1.26.0` and
`DATABRICKS_AUTH_TYPE=github-oidc-azure`. From `bundles/governance-observability`, it runs
`databricks bundle validate --strict -t "$BUNDLE_TARGET"`, then, only on success,
`databricks bundle deploy -t "$BUNDLE_TARGET" --auto-approve`. Runs are serialized per environment.
There are no preview or approval jobs; GitHub environment protection rules, if configured, still
apply. The bundle's production target requires the `main` branch.

## Manual deployment

Run from the repository root, after the [local validation](#local-validation) setup, with an identity
that has the [deployer permissions](deployer-permissions.md).

```bash
export DATABRICKS_HOST=https://<workspace-url>      # see environments.md
export ABAC_WAREHOUSE_ID=<warehouse-id>
# authenticate, e.g. `databricks auth login --host "$DATABRICKS_HOST"`

ENV=dev
CATALOG=core                                        # settings/$ENV/$CATALOG.yml holds the catalog scopes
mkdir -p .uc-abac-deploy
STAGE_ROOT="$(mktemp -d .uc-abac-deploy/local.XXXXXX)"
python scripts/uc_abac_config.py \
  --target-environment "$ENV" --catalog "$CATALOG" \
  --config-dir "$STAGE_ROOT/config" --settings-file "$STAGE_ROOT/settings.yml" \
  --discover-schemas

abac --settings-file "$STAGE_ROOT/settings.yml" deploy \
  --config-dir "$STAGE_ROOT/config" \
  --warehouse-id "$ABAC_WAREHOUSE_ID" \
  --dry-run
```

Scope flags (`--tag-assignment-scopes`, …) override the generated settings file. Keep every
pattern below the selected catalog: `<catalog-name>.*` or `<catalog-name>.<schema-name>.*`.
Manual CLI calls bypass the workflow's override checks, so review their scopes explicitly.

Review the plan, then rerun without `--dry-run`.
Always deploy the staged configuration, never the source YAML directly. Core / IDP catalog-level
masks and classification filters express catalog-wide intent only: staging copies them onto each
schema and removes the catalog attachments. `--discover-schemas` lists live schemas in the selected
catalog, including ones absent from YAML, except the system `information_schema`. It does not add
tags, comments, data grants or objects to discovered schemas. Listing errors fail staging; the
deployer must have visibility of every governed schema and `MANAGE` on it. New schemas created
after staging are covered on the next staging/deploy run, not automatically at creation time.
Default catalogs are unchanged.

IDP policies call the environment's **core** `platform_governance` UDFs using fully qualified
names. Deploy those UDFs first; IDP deployment neither stages nor changes the core catalog.
Governed tags are not deployed from here; they are managed in self-service platform-services
([provisioning-order.md](provisioning-order.md#governed-tags-and-assign)).

## GitHub workflows (WIP)

[deploy-uc-abac.yml](../.github/workflows/deploy-uc-abac.yml) is the single manually dispatched
ABAC workflow. It remains **work in progress**, not the supported deployment path. It authenticates
with GitHub OIDC and installs Declarative ABAC `v0.17.1`.

Select an environment; the workflow runs each configured `core`, `idp` and `default` catalog in
that order. Dev, test, UAT and preprod configure all three; prod-default configures core and IDP;
prod-analytics configures default only. An environment with none of these settings fails.
Each catalog is staged separately with [uc_abac_config.py](../scripts/uc_abac_config.py), so
fetching, planning and deployment remain limited to that catalog and its descendant scopes.

1. `validate` stages and validates every configured catalog, then verifies authentication.
2. `deploy-preview` discovers live schemas and runs `abac deploy --force --dry-run` for each
   catalog. All previews must succeed before approval or deployment. With `dry_run: true` (the
   default), the workflow stops after preview.
3. With `dry_run: false`, `<target_environment>-approval` gates deployment. The `deploy` job
   rediscovers schemas and deploys core before IDP, followed by default. Review inventory changes
   since preview. A failure stops subsequent catalogs; changes already applied are not rolled back.
4. After all catalog deployments succeed, a separate `dump` job snapshots the full environment
   once. The `verbose` input controls dump logging. A failed deployment skips the dump; a failed
   dump fails the workflow.

Catalog scopes come exclusively from `settings/<env>/<catalog>.yml`; workflow or environment scope
overrides are rejected. To change scopes, update and review those settings. The staging directory
must be empty, and each scope must stay below its catalog. The optional `warehouse_id` input
overrides `ABAC_WAREHOUSE_ID` (or its legacy GitHub variable), which overrides the common settings.
Dev, UAT and prod-default have configured warehouse IDs; test and preprod are pending, and
prod-analytics remains unset. Supply a warehouse override or GitHub variable when unset.

Runs for the same environment are serialized to protect the shared snapshot; different environments
may run in parallel. Always run with `dry_run: true` first and review every catalog's plan.
`deploy-uc-tags.yml.disable` remains disabled: governed tags are managed in self-service.

### Shared and catalog settings

`settings/<env>/common.yml` holds shared runtime settings:

```yaml
warehouse_id: "8500f0d8c55256fd"  # UAT example
target_schema: aal2_test_uat_core.platform_governance  # UAT example
exclude_tables: governed_tag_assigners,group_assumers
per_catalog_information_schema: true
warn_on_nonexistent_securables: true
```

`settings/<env>/<catalog>.yml` holds the concrete catalog name and lifecycle scopes only.
For example, the UAT core workflow uses:

```yaml
catalog_name: aal2_test_uat_core
tag_assignment_scopes: "aal2_test_uat_core.*"
# Other lifecycle scope keys remain independently enabled or disabled.
```

An empty scope string disables that feature in settings; enabled features default to
`<catalog-name>.*`. Configured scopes are comma-separated fully qualified descendant patterns,
for example `aal2_test_uat_core.customer_silver.*,aal2_test_uat_core.customer_gold.*`.
Deeper patterns such as `aal2_test_uat_core.customer_silver.orders.*` are accepted too.
Another catalog's prefix, an unqualified schema, a bare catalog name, or a global `*` is rejected.
Existing enabled/disabled feature defaults are preserved; schema creation remains off unless selected.

The preparation step merges common and catalog settings into
`.uc-abac-deploy/<env>-<catalog>-settings.yml`, outside the staged resource directory.
Use that generated file with the CLI, not either source settings file directly.

### Governance snapshots

| Environment | `target_schema` |
| --- | --- |
| `dev` | `aal_dev_core.platform_governance` |
| `test-default` | `aal_test_core.platform_governance` |
| `uat-default` | `aal2_test_uat_core.platform_governance` |
| `preprod-default` | `aal_prp_core.platform_governance` |
| `prod-default` | `aal_prod_core.platform_governance` |
| `prod-analytics` | `aal2_prod_anlx_default.platform_governance` |

Dumping writes queryable governance tables (including securables, tags, privileges, policies,
principals and function rules), not raw YAML files. Existing snapshots are refreshed atomically
per table by the framework. Every environment's common settings exclude `governed_tag_assigners`
and `group_assumers`; neither is read or refreshed, and existing snapshot tables keep their old contents.
The deployer needs read visibility across all configured catalogs,
plus `USE CATALOG`, `USE SCHEMA`, `CREATE TABLE` and `MODIFY` on the snapshot tables.
Provision the schema first; otherwise the dump also requires `CREATE SCHEMA` on the destination catalog.
See [dumping state](https://uc-declarative-abac.readthedocs.io/en/latest/deploying/dumping-state.html)
and [deployer permissions](deployer-permissions.md).

For a manual deployment followed by a full-environment snapshot, add
`--dump-config-dir "$STAGE_ROOT/dump"` to the preparation command, then after a successful deploy run:

```bash
abac --settings-file "$STAGE_ROOT/settings.yml" dump \
  --config-dir "$STAGE_ROOT/dump" --warehouse-id "$ABAC_WAREHOUSE_ID"
```

Run these checks locally after installing the CLI; neither connects to Databricks:

```bash
python -m unittest discover -s scripts -p 'test_uc_abac_config.py' -v
bash .github/scripts/test-deploy-uc-abac.sh
bash .github/scripts/test-run-uc-abac-catalogs.sh
bash .github/scripts/test-dump-uc-abac.sh
```

The Python tests check shared settings, catalog-prefix validation and offline validation of every
configured environment/catalog pair. The shell tests mock `abac` to check catalog ordering,
preview/deploy and dump arguments, warehouse overrides and failure propagation.

To add a catalog type or environment: add `settings/<env>/common.yml` if needed and
`settings/<env>/<catalog>.yml` with `catalog_name` matching a declared resource, then add the environment to
the `target_environment` options of `deploy-uc-abac.yml`. Only core, IDP and default catalog
settings are deployed by this workflow.
For a core / IDP environment, its core resource also supplies `principals.automation_admin`,
`principals.users_admin` and
the fully qualified `policy_functions` names used by both catalogs. Match the actual core
`catalog_name`, not the workspace or group environment token. Ensure the environment contributor
parent group and its nested pipeline contributor groups are already synced.

> `preprod-default` deploys `aal_prp_core`, `aal_prp_idp` and the placeholder `aal_prp_default`;
> `prod-default` deploys `aal_prod_core` and `aal_prod_idp`. Both use full lifecycle scopes like test/uat.

## GitHub environment configuration

| Kind | Name |
| --- | --- |
| Variables | `DATABRICKS_HOST` (required), `ABAC_WAREHOUSE_ID` (optional fallback; legacy `UC_ABAC_WAREHOUSE_ID` still read) |
| Secrets | `ARM_CLIENT_ID`, `ARM_TENANT_ID`, `DATABRICKS_ACCOUNT_ID` |
| File | `settings/<env>/common.yml` with `warehouse_id`, `target_schema` and shared runtime flags |
| File | `settings/<env>/<catalog>.yml` with `catalog_name` and catalog-dependent scopes |

The workflow's `validate`, `deploy-preview`, `deploy` and `dump` jobs set `environment` to the
target environment so its secrets are selected. Keep the secrets in that GitHub environment;
no repository-level copies are needed.

Create a separate `<target_environment>-approval` environment for each target (for example,
`dev-approval`) and configure its required reviewers in GitHub. This configuration is **pending**:
referencing an environment alone does not enforce approval, and without required reviewers the
gate proceeds automatically. The approval environment needs no Databricks secrets.
Keep reviewer protection on the approval environment rather than the target environment if
validation and preview should run without approval.

## Local validation

```bash
python -m venv .venv && source .venv/Scripts/activate   # Windows Git Bash
pip install "git+https://github.com/databricks-solutions/uc-declarative-abac.git@v0.17.1"
pip install tzdata                                       # Windows only

# stage like CI: one catalog + shared dependencies and merged settings
mkdir -p .uc-abac-deploy
STAGE_ROOT="$(mktemp -d .uc-abac-deploy/local.XXXXXX)"
python scripts/uc_abac_config.py \
  --target-environment dev --catalog core \
  --config-dir "$STAGE_ROOT/config" --settings-file "$STAGE_ROOT/settings.yml"

abac --settings-file "$STAGE_ROOT/settings.yml" validate --config-dir "$STAGE_ROOT/config"
```

Validation is offline. Only referenced definitions are staged, because unreferenced definitions
fail validation. Staging resolves these definitions and expands catalog-wide ABAC onto declared
schemas, then writes self-contained resources with no catalog mask/filter attachments.
Omitting `--discover-schemas` performs no workspace requests; do not use that offline stage for
deployment when undeclared schemas need coverage. Generated files under `.uc-abac-deploy/` are
ignored by Git.

## Self-service files

After changing grant policies, regenerate the catalog-level files and copy them to the
[self-service repositories](environments.md):

```bash
python scripts/generate_self_service_permissions.py          # regenerate
python scripts/generate_self_service_permissions.py --check  # fail if stale
```
