# Governance dependencies for domain owners

This diagram shows who prepares each part of data access and how the controls work together.
It describes dependencies and read access, not an automated provisioning sequence.
[Open the visual HTML version](governance-dependencies.html).

```mermaid
flowchart TD
    G["1. Create the access group<br/>GIAM / Entra ID"]
    I["2. Onboard the group to the Databricks account (AIM)<br/>and, if needed, the workspace<br/>dbx-platform-iac"]
    T["3. Create governed tags and grant ASSIGN<br/>to the tagging identity<br/>Self-service platform-services"]
    C["4. Grant catalog access<br/>Self-service"]
    P["5. Configure, compare and deploy governance<br/>This repository + Declarative ABAC"]
    GR["Grant policies<br/>Grant / revoke access below the catalog"]
    Q{"Can the group use the catalog and schema<br/>and SELECT the table?"}
    NO["No table access"]
    M["PII column masks<br/>Protect matching column values"]
    F["Row filters<br/>Restrict matching table rows"]
    R["Result: permitted rows<br/>with PII protected where required"]

    G --> I
    I --> T
    I --> C
    I --> P
    T -.->|for tag-based controls| P
    P --> GR
    C --> Q
    GR --> Q
    Q -->|No| NO
    Q -->|Yes| M
    Q -->|Yes| F
    P --> M
    P --> F
    T -.->|tags identify protected data| M
    T -.->|tags identify protected data| F
    M --> R
    F --> R
```

## What this means

- **Groups and workspace access:** GIAM / Entra ID owns group membership.
  [dbx-platform-iac](https://github.developer.allianz.io/data-platforms/dbx-platform-iac)
  onboards the group to the account and, where workspace resources are needed, to the workspace.
- **Tags:** Self-service platform-services owns governed tags and grants `ASSIGN` to each tagging
  identity, such as a deployment or pipeline identity. The identity also needs permission to tag
  the target object. Tags must be applied to the data for tag-based controls to match; tags are
  not needed for every grant.
- **Catalog access:** Self-service manages catalog-level permissions. Readers need `USE CATALOG`,
  `USE SCHEMA` and `SELECT`; a catalog grant alone does not grant access to table data. Other
  grants or ownership can also provide table access.
- **Grant policies:** The framework matches conditions such as object type, name or tags within
  the configured scope, or grants directly on the attached object. It applies ordinary
  `GRANT` / `REVOKE` statements at deployment time. New or retagged objects are reconciled on the
  next run, not immediately. These are framework pseudo-policies, not native ABAC grant policies.
- **PII masks:** After a reader has access, applicable masks protect tagged column values at query
  time. This repository uses one shared masking function for all PII categories. Multiple distinct
  effective masks for the same column and user can cause an error; sharing a function alone does
  not prevent a conflict if its arguments differ. Different columns may have different masks.
- **Row filters:** After a reader has access, applicable filters restrict rows at query time.
  The current classification filter allows all rows or no rows for a table, depending on the
  reader's entitlements. Masks and filters narrow access; they do not grant it.

Some principals are exempt from individual masks or filters. See
[how access is resolved](access-resolution.md) for the applicable groups and
[provisioning order](provisioning-order.md) for deployment prerequisites.
For mask and filter conflict rules, see
[Azure Databricks policy evaluation](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/abac/policy-evaluation).
