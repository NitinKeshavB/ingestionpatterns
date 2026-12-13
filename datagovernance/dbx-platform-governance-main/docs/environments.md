# Environments and self-service repositories

Environment names match the GitHub environments, the `settings/<env>/` folders and the folders under
[configs/resources/catalogs/](../configs/resources/catalogs/). Mapping as defined in
[dbx-platform-iac](https://github.developer.allianz.io/data-platforms/dbx-platform-iac#environments-and-self-service-repositories);
workspace URLs from the
[Allianz_Australia customer portal page](https://cmp.allianz.net/spaces/ADPPO/pages/3000174300/Allianz_Australia).

| Environment | Alias | Workspace URL | Self-service repository |
| --- | --- | --- | --- |
| `dev` | aal dev default | <https://adb-1864378597730899.19.azuredatabricks.net> | [adp-databricks-customer/aal](https://github.developer.allianz.io/adp-databricks-customer/aal) |
| `test-default` | aal test default | <https://adb-7405617043864981.1.azuredatabricks.net> | [adp-databricks-customer/aal](https://github.developer.allianz.io/adp-databricks-customer/aal) |
| `uat-default` | aal2 test uat | <https://adb-7405610148477285.5.azuredatabricks.net> | [adp-databricks-customer/aal2](https://github.developer.allianz.io/adp-databricks-customer/aal2) |
| `preprod-default` | pre-prod, aal prod, prod-hotfix | <https://adb-7405618759753200.0.azuredatabricks.net> | [adp-databricks-customer/aal](https://github.developer.allianz.io/adp-databricks-customer/aal) |
| `prod-default` | aal prod default | `TODO` | [adp-databricks-customer/aal](https://github.developer.allianz.io/adp-databricks-customer/aal) |
| `prod-analytics` | aal2 prod anlx | `TODO` | [adp-databricks-customer/aal2](https://github.developer.allianz.io/adp-databricks-customer/aal2) |

Generated catalog-level permission files for these repositories live in
[self-service/aal/](../self-service/aal/) and [self-service/aal2/](../self-service/aal2/)
(see [self-service/README.md](../self-service/README.md)).
