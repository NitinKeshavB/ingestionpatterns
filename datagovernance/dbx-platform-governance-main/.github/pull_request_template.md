<!-- PR title: conventional commit style, e.g. `feat: add idp schema readers`, `fix: uat core scopes`. -->

## Summary

<!-- What changes and why. Link the issue / backlog item if there is one. -->

## Type of change

- [ ] Configuration (`configs/definitions`, `configs/resources/catalogs/<env>`)
- [ ] Settings / lifecycle scopes (`settings/<env>/<catalog>.yml`)
- [ ] Workflow / CI (`.github/`)
- [ ] Scripts / self-service generation
- [ ] Documentation only

## Scope

<!-- Tick every environment + catalog this PR can affect when deployed. -->

| Environment | core | idp | default | other |
| --- | --- | --- | --- | --- |
| dev | [ ] | [ ] | [ ] | |
| test-default | [ ] | [ ] | | |
| uat-default | [ ] | [ ] | [ ] | |
| prod-analytics | | | [ ] | |
| prod-default / preprod-default | | | | |

Lifecycle impact (tick if this PR enables or widens any of these):

- [ ] `policy_deletion_scopes` – existing policies may be dropped
- [ ] `privilege_management_scopes` – grants may be revoked
- [ ] `securable_modification_scopes` / `securable_creation_scopes`
- [ ] `tag_management_scopes`

## Validation

- [ ] `abac --settings-file <generated-settings.yml> validate --config-dir <staged-config-dir>` passes for each affected env + catalog
      (see `docs/deployment.md` → Local validation)
- [ ] Dry run (`dry_run: true`) of `deploy-uc-abac-<catalog>-catalog.yml`
      reviewed for each affected env + catalog – link runs below
- [ ] Grant policies changed → `python scripts/generate_self_service_permissions.py --check` passes
      and self-service repos updated
- [ ] Docs updated (`docs/`, `README.md`) where behaviour or layout changed

<!-- Dry-run links / notable planned changes (revokes, policy deletions): -->

## Deployment notes

<!-- Order of rollout, required deployer permissions (docs/deployer-permissions.md), follow-ups. -->

- [ ] No secrets, workspace hosts or warehouse IDs committed
