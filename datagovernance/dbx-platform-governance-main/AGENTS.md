# Repository guidance

This repository contains declarative Unity Catalog governance for the AAL Databricks platform.
Read [README.md](README.md) for ownership boundaries and [docs/README.md](docs/README.md) for
the documentation index before making changes.

## Source of truth and ownership

- YAML in `configs/definitions/` and `configs/resources/` is the deployed governance source of
  truth. Keep reusable templates separate from environment-specific resource instances.
- `self-service/` contains generated catalog-level permissions. Do not edit these files by hand;
  follow [self-service/README.md](self-service/README.md) to regenerate and check them.
- Governed-tag definitions and `ASSIGN` permissions are owned by self-service platform-services,
  not this repository. See [docs/provisioning-order.md](docs/provisioning-order.md).
- Keep grants, tag assignments, ABAC policies, UDFs, and deployment scopes within this
  repository's documented ownership boundaries.

## Framework references

This repository uses the public
[UC Declarative ABAC repository](https://github.com/databricks-solutions/uc-declarative-abac)
and its [documentation](https://uc-declarative-abac.readthedocs.io/). The shared setup action
defines the framework install source and ref; update the linked framework documentation when that
configuration changes. See [docs/framework.md](docs/framework.md).

## Validation and deployment

- Run `python scripts/test_uc_abac_config.py` when changing the configuration staging utility.
- Use the framework's offline `abac validate` command for configuration changes; see
  [docs/deployment.md](docs/deployment.md#local-validation) for setup and staging instructions.
- Deployment is currently documented as manual. Always review a `--dry-run` before executing
  changes against a workspace. Follow [docs/deployer-permissions.md](docs/deployer-permissions.md)
  and [docs/deployment.md](docs/deployment.md).
- Keep scopes constrained to the selected catalog and do not add catalog-level grants here.

## Documentation

Update the relevant page in `docs/` and its entry in [docs/README.md](docs/README.md) when adding
or changing project documentation. Keep repository paths, framework links, deployment status, and
ownership descriptions consistent with the implementation.
