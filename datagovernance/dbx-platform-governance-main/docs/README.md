# Documentation

| Document | Content |
| --- | --- |
| [governance-dependencies.html](governance-dependencies.html) ([Markdown](governance-dependencies.md)) | Business-facing diagram of identity, tag and catalog prerequisites and data-access controls. |
| [permissions-model.md](permissions-model.md) | **Start here.** UC hierarchy, usage privileges, ownership vs `MANAGE` vs `ALL PRIVILEGES`, and schema-only expansion of catalog-wide ABAC intent. |
| [access-resolution.md](access-resolution.md) ([offline HTML](access-resolution.html)) | Read resolution; core / IDP schema ABAC coverage; contributor, workspace admin and category viewer exemptions. |
| [access-roles.md](access-roles.md) | Data-access roles, GIAM naming and contributor parent membership, reader request-access destinations, ABAC viewer groups, operating loop. |
| [grant-policies.md](grant-policies.md) | Framework grants; IDP hub / mart mappings, test / backup cleanup, generated tags and readers, central keys, and non-deployed data-owner / cost-center metadata. |
| [limits.md](limits.md) | UC limits, core / IDP policy budget per governed schema, exemption principal counts, GIAM group proliferation. |
| [provisioning-order.md](provisioning-order.md) ([offline HTML](provisioning-order.html)) | Permission allocation order, supported central-tag assignments, contributor nesting, core UDF prerequisites for IDP, and checklist. |
| [deployer-permissions.md](deployer-permissions.md) | Deployer permissions, including schema discovery and cross-catalog UDF access. |
| [framework.md](framework.md) | Framework mechanics, schema policy expansion, definitions vs resources, feature scopes, settings, upgrading. |
| [deployment.md](deployment.md) | Manual ABAC deployment, consolidated catalog workflow, schema discovery, post-deploy dump exclusions, offline validation, self-service regeneration. |
| [environments.md](environments.md) | Supported deployment environments, workspace URLs and self-service repositories. |
| [backlog.md](backlog.md) | Open governance work, supported central-tag value and `ASSIGN` checks, and completed per-category PII configuration. |

The standalone HTML pages work offline. Keep the access-resolution and provisioning-order HTML
pages in sync with their Markdown counterparts when updating either version.
