# Unity Catalog permissions model

How Unity Catalog (UC) evaluates privileges, and why that shapes what this repository can and
cannot manage. Source: [Unity Catalog permissions model concepts](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/access-control/permissions-concepts)
and the [privileges reference](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/access-control/privileges-reference).

## 1. Hierarchy and usage privileges

```text
metastore
└── catalog            USE CATALOG, BROWSE, CREATE SCHEMA, MANAGE, ...
    └── schema         USE SCHEMA, CREATE TABLE / FUNCTION / VOLUME, MANAGE, ...
        └── table / view / volume / function   SELECT, MODIFY, READ VOLUME, EXECUTE, APPLY TAG, MANAGE, ...
```

Every data operation needs **all three** levels:

| Operation | Required |
| --- | --- |
| Read a table | `USE CATALOG` + `USE SCHEMA` + `SELECT` |
| Write a table | `USE CATALOG` + `USE SCHEMA` + `MODIFY` |
| Create a table | `USE CATALOG` + `USE SCHEMA` + `CREATE TABLE` |
| Execute a function | `USE CATALOG` + `USE SCHEMA` + `EXECUTE` |
| Read a volume | `USE CATALOG` + `USE SCHEMA` + `READ VOLUME` |

`SELECT` on a table without `USE CATALOG` / `USE SCHEMA` on its parents reads nothing. Only catalog /
schema owners or `MANAGE` holders can grant the usage privileges, which keeps table owners from
sharing outside approved boundaries.

## 2. Inheritance

- A privilege granted on a catalog or schema applies to **all current and future** children.
  This repository grants on the **schema**, so every table / volume / function in it inherits.
- Denials inherit the same way, whether set by `GRANT` or by an ABAC policy.
- Metastore-level grants do **not** inherit (except `READ METADATA`, see below).
- **Ownership does not inherit**, but the owner of a container can manage all of its children.

## 3. Ownership vs `MANAGE` vs `ALL PRIVILEGES`

These three are often confused. They are **not** interchangeable:

| Capability | Owner | `MANAGE` | `ALL PRIVILEGES` |
| --- | --- | --- | --- |
| Read / write / create on the object | yes (implied) | **no** – must grant itself | yes |
| `GRANT` / `REVOKE` on the object | yes | yes | **no** |
| Create / drop ABAC policies on the object | yes | yes | **no** |
| View ABAC policies / policy definitions | yes | yes | **no** |
| Transfer ownership, drop the object | yes | yes | no |
| Manage child objects | yes (implied) | yes (inherited) | no |
| Number of holders | exactly one | many | many |
| Visible in `SHOW GRANTS` | no (shown as owner) | yes | yes |

### `ALL PRIVILEGES`

Implies every **data** privilege applicable to the object type (e.g. `SELECT`, `MODIFY`, `APPLY TAG`
on a table; all schema-level privileges on a schema). It explicitly **excludes**:

- `MANAGE`
- `READ METADATA`
- `EXTERNAL USE SCHEMA`, `EXTERNAL USE LOCATION`

> A principal with `ALL PRIVILEGES` on a catalog can read, write and create everything in it, but
> **cannot grant, revoke, or attach / inspect ABAC policies**. `ALL PRIVILEGES` is therefore not a
> sufficient deployer permission for this repository.

### `MANAGE`

Lets a principal grant / revoke, transfer ownership, drop, and manage ABAC policies **without being
the owner**. Granted on a container, it applies to all children.

`MANAGE` has **reduced usage-privilege requirements** for metadata operations:

| `MANAGE` held on | Usage privileges still needed |
| --- | --- |
| catalog | none |
| schema | `USE CATALOG` on the parent catalog |
| table / volume / function | `USE CATALOG` + `USE SCHEMA` on the parents |

Data access is **not** included: a `MANAGE` holder still needs `USE CATALOG`, `USE SCHEMA` and
`SELECT` to read data (it can grant those to itself).

### Composite and child privileges

`MANAGE` is a composite privilege with two children. Composite and child privileges are granted and
revoked **independently** – revoking `MANAGE` does not revoke an explicitly granted child.

| Child of `MANAGE` | Meaning |
| --- | --- |
| `READ METADATA` | Read-only visibility into an object's metadata (grants, policies, properties) without the ability to change them. When granted on the **metastore** it inherits to every object and needs no usage privileges. |
| `MANAGE ACCESS CONTROL` | The access-management subset of `MANAGE`: privileges, ownership, ABAC policies. It **cannot be granted** – only **denied** through an [ABAC DENY policy](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/abac/deny-policies) to carve access management out of an otherwise `MANAGE`-holding principal. |

### `BROWSE`

Granted at catalog level. Shows that objects exist (name, description, tags) and allows access
requests, without `USE CATALOG` / `USE SCHEMA` and without data access. Managed in self-service
together with `USE CATALOG`.

## 4. ABAC requirements

### Governed-tag assignment

Applying a governed tag requires both authority over the object (ownership or `APPLY TAG`, plus
required parent usage privileges) and `ASSIGN` on the governed tag. Neither permission substitutes
for the other.

For `aal_business_domain`, `ASSIGN` intentionally permits **every allowed value**, regardless of
the assignee's domain group name. It is not scoped per value. Schema-level contributor-write
grants provide `APPLY TAG`; contributor-read grants on source schemas do not. Assigning a value
does not grant the assignee data access for that domain.

Tag definitions and assignees are owned by self-service platform-services; see
[the business-domain assignment model](provisioning-order.md#business-domain-assignment-model).

From [row filter and column mask policies](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/abac/policies):

| Action | Requires |
| --- | --- |
| Create / edit / drop a policy | `MANAGE` or ownership on the securable it is attached to, plus `EXECUTE` on the UDF |
| Show / describe a policy | `READ METADATA` or `MANAGE` on the securable, or ownership |
| See rows in `information_schema.abac_policy_definitions` | `MANAGE` on the securable the policy is attached to |
| Use a governed tag in a policy condition | the governed tag must exist and be assigned to the objects |

## 5. Implications for this repository

| Fact | Consequence |
| --- | --- |
| The deployer has **no `MANAGE` on the catalogs**. | It cannot grant `USE CATALOG` / `BROWSE` or attach catalog-level policies. Those come from the [self-service repositories](environments.md). Privilege scopes are `<catalog>.*`, which excludes the catalog node, so `grants|domain|traverse` is compiled but **not** applied. |
| `ALL PRIVILEGES` (e.g. for workspace admins via self-service) excludes `MANAGE` and `READ METADATA`. | It does not let the deployer grant, attach policies or read existing policies. |
| Grants and policies are attached at **schema** level. | The deployer needs `MANAGE` (or ownership) on every governed schema, and `USE CATALOG` on the catalog to exercise it. |
| Core / IDP masks and filters are defined as catalog-wide intent in source YAML. | Staging expands them to each declared or discovered schema, excluding `information_schema`, and removes catalog attachments. Always deploy staged configuration; live discovery needs visibility of all schemas. |
| The engine diffs ABAC policies via `system.information_schema.abac_policy_definitions`. | Without `MANAGE` on a schema the engine **cannot see** existing policies there; it will try to recreate them and fail. |
| Users need `USE CATALOG` + `USE SCHEMA` + `SELECT`. | A schema grant from this repo is useless until self-service has granted `USE CATALOG` to the same group. Use [scripts/generate_self_service_permissions.py](../scripts/generate_self_service_permissions.py) to keep them aligned. |
| Grants inherit, ownership does not. | Schema-level grants cover future tables. Object owners (pipeline SPs) keep full control of their tables but cannot widen access beyond the schema / catalog boundary. |

Full deployer checklist: [deployer-permissions.md](deployer-permissions.md).
