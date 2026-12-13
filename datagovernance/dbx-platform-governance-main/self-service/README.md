# Self-service catalog permissions

Generated files for the self-service repository. They are **not** consumed by
uc-declarative-abac. Do not edit by hand — regenerate with `make self-service`
(`make self-service-check` fails when they are stale).

Each `100-permissions-catalog-<catalog>.yaml` grants `USE_CATALOG` + `BROWSE` on
the catalog to every principal the governance configs grant access to anywhere
inside it. Principals of disabled policies (`to: []`) are taken from the
policy's commented `# to:` block and marked `# pending`. Mask and filter
principals are excluded.

| Folder | Workspaces |
|---|---|
| `aal2/` | test-uat, prod-analytics |
| `aal/` | all other workspaces (dev-default, test-default, preprod, prod-default) |

Admin and automation grants (e.g. `ALL_PRIVILEGES` for workspace admins) are
maintained separately in the self-service repository.
