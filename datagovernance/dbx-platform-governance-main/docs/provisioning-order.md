# Provisioning order and prerequisites

Permissions are built up in layers owned by different repositories. Each layer depends on the
previous one; a deployment from this repository fails or has no effect if an earlier layer is
missing.

```mermaid
flowchart TD
    A["1. Identities synced: Entra ID / GIAM groups, SPs<br/>(dbx-platform-iac)"]
    B["2. Compute + compute permissions<br/>(dbx-platform-iac)"]
    C["3. Catalog exists; USE CATALOG / BROWSE for groups;<br/>deployer: USE CATALOG + MANAGE on schemas<br/>(self-service)"]
    D["4. Governed tags exist; deployer has ASSIGN<br/>(self-service – aal platform-services)"]
    E["5. Schemas exist<br/>(created outside this repo)"]
    F["6. ABAC UDFs in platform_governance<br/>(this repo – always engine-managed)"]
    G["7. Tags assigned to schemas / tables / columns<br/>(this repo + contributors at create)"]
    H["8. Grant policies → GRANT / REVOKE on schemas<br/>(this repo)"]
    I["9. Mask and filter policies attached to schemas<br/>(this repo)"]
    A --> B --> C --> D --> E --> F --> G --> H --> I
```

This is the **dependency order**, not necessarily the engine's internal execution order.

## Prerequisites checklist

| Must exist | Why | Owner |
| --- | --- | --- |
| Groups / SPs referenced in `to:` / `except:` | Unresolvable principals fail the run | `dbx-platform-iac` (identity sync) |
| Environment contributor parent group with pipeline contributor groups nested in it; automation-wsadmin and users-wsadmin groups | Contributors and automation bypass masks / filters across core and IDP; users-wsadmin bypasses row filters only; PII viewer groups bypass only their category | GIAM / `dbx-platform-iac` (identity sync) |
| Catalog | Engine never manages catalog-level grants here | self-service |
| `USE CATALOG` for every consuming group | Schema grants are useless without it ([permissions-model.md](permissions-model.md#1-hierarchy-and-usage-privileges)) | self-service (generated from [self-service/](../self-service/)) |
| Deployer `USE CATALOG` + `MANAGE` (or ownership) on governed schemas | Needed to grant, attach and **read** policies | self-service / catalog owner |
| Schemas | Deploy workflows pass no `--securable-creation-scopes` | outside this repo |
| Governed tags | Required before assignment and before use in policy conditions | self-service ([platform-services](#governed-tags-and-assign)) |
| `ASSIGN` on governed tags for the deployer | Governed tags refuse assignment otherwise | self-service ([platform-services](#governed-tags-and-assign)) |
| UDFs in the environment's core `platform_governance` | Deploy core UDFs before IDP policies, which reference them across catalogs; deployer needs `USE CATALOG`, `USE SCHEMA` and `EXECUTE` | this repo ([abac_udfs.yaml](../configs/definitions/functions/abac_udfs.yaml)) |
| SQL warehouse + `CAN USE` | All UC changes run as SQL | `dbx-platform-iac` |

Full deployer permission list: [deployer-permissions.md](deployer-permissions.md).

## Governed tags and ASSIGN

Governed tags (keys, allowed values) and `ASSIGN` on them are managed by the self-service
platform-services config:
[adp-databricks-customer/aal `config/aal/platform-services/100-governed-tags.yaml`](https://github.developer.allianz.io/adp-databricks-customer/aal/blob/main/config/aal/platform-services/100-governed-tags.yaml).
Neither this repository nor workspace admins can create governed tags. This repository only
**assigns** them and uses them in policy conditions.

- **Keys:** platform-services keys are snake_case; custom tags get the `aal_` prefix by default,
  so `business_domain` becomes the UC key `aal_business_domain`. Central tags retain their
  unprefixed names, including `cif_flag`, `data_availability`, `data_integrity`,
  `data_residency`, `regulatory_scope` and `retention_class`. Verify these keys and allowed
  values in platform-services. `data_owner` and `cost_center` are free-text tags, which are
  unsupported for assignment, so they are not emitted.
- **Custom tags** (`custom_governed_tags`): each tag lists its `assignees`, which get `ASSIGN`.
  `aal_business_domain` is shared by the authorized contributor groups, as are shared tags such as
  `quality_tier`, `pii_category` and `backup_policy`. Assignees also include the configured workspace
  admin groups.
- **Central tags** (`governed_tags_assign`): principals listed there get `ASSIGN` on all central
  (Global, unprefixed) tags.
- **Deployer:** the identity running `abac deploy` needs `ASSIGN` on every tag it stamps, so it
  (or a group it belongs to) must be an assignee of each tag.

### Business-domain assignment model

Business domains use one governed tag, `aal_business_domain`, with the 17 allowed values in
[policy_grants_business_domains.yaml](../configs/resources/governed_tags/policy_grants_business_domains.yaml).
Separate key-only domain tags and their Discovery pages are no longer part of this model.

`ASSIGN` is granted on the tag, not on individual allowed values. **This is intentional:** an
authorized assignee can set any allowed business-domain value, not just the value matching its
group name. For example, a finance contributor may classify an object as `customer` when appropriate.
There is no per-value `ASSIGN` restriction.

Object permissions remain a separate boundary: the assignee must also own the object or have
`APPLY TAG` on it, with the required parent usage privileges. `ASSIGN` alone does not permit tagging
objects outside that boundary. Read-only source access does not grant tagging rights.

Grant policies match the selected value exactly through `has_tags: {aal_business_domain: <value>}`;
permission to assign the tag does not itself grant access to data in that domain.

Subdomain tags are out of scope until the subdomains are finalised.
[configs/resources/governed_tags/](../configs/resources/governed_tags/) is a reference copy of the
requested tags and is not deployed.
