# How access is resolved

How a read on a core-catalog table is decided, end to end. The same ABAC rules cover IDP tables;
their coarse grants remain table-driven. Mirrors the deployed configuration in
[configs/definitions/](../configs/definitions/). Privilege semantics: [permissions-model.md](permissions-model.md).
Roles: [access-roles.md](access-roles.md).

Every read passes three gates in order. Gates 0 and 1 **grant**; gate 2 only ever **narrows**.

| Gate | Mechanism | Matched by | Managed in |
| --- | --- | --- | --- |
| 0 · Traverse | `USE CATALOG` (+ `BROWSE`) on the catalog | group | self-service |
| 1 · Coarse grant | contributor: `USE SCHEMA` + `read` / `write` / `create` on `<domain>_{silver,gold}`<br/>silver-reader / gold-reader: `USE SCHEMA` + `read` | contributor, readers: **schema name**<br/>readers (tag-driven, disabled): **governed tags** `aal_quality_tier` + `aal_business_domain=<value>` | this repo (grant policies → `GRANT`) |
| 2 · ABAC | Row filters and column masks | **governed tags** | this repo (native UC ABAC policies) |

## 1. Resolution pipeline

```mermaid
flowchart TD
    ID([Identity: user or service principal]) -->|member of| GRP["Entra ID / GIAM groups<br/>synced to account groups (dbx-platform-iac)"]
    GRP --> S0{"0 · USE CATALOG on catalog?<br/>(self-service)"}
    S0 -->|no| DENY0["PERMISSION_DENIED"]
    S0 -->|yes| S1

    subgraph S1["1 · Coarse grant"]
        direction LR
        C["contributor — schema name<br/>USE SCHEMA + read + write + create<br/>&lt;domain&gt;_silver · &lt;domain&gt;_gold"]
        SR["silver-reader — schema name (+ tags, disabled)<br/>USE SCHEMA + read<br/>&lt;domain&gt;_silver | aal_quality_tier = silver + aal_&lt;domain&gt;"]
        GR["gold-reader — schema name (+ tags, disabled)<br/>USE SCHEMA + read<br/>&lt;domain&gt;_gold | aal_quality_tier = gold + aal_&lt;domain&gt;"]
    end

    S1 -->|no role on this schema| DENY1["PERMISSION_DENIED"]
    SR & GR -->|SELECT granted, policies apply| S2
    C -->|nested in environment contributor: exempt from masks and filters| OUT

    subgraph S2["2 · ABAC — account users; exemptions differ by policy"]
        direction LR
        subgraph RF["Row filter — one per table (data_classification)"]
            direction TB
            RF1["public / internal → no filter"]
            RF2["confidential → abac-dc-conf-viewer or abac-dc-strconf-viewer"]
            RF3["strictly_confidential → abac-dc-strconf-viewer"]
            RF4["not_defined, or pii_present = not_defined → no rows for non-exempt principals"]
        end
        subgraph CM["Column masks — per column (aal_pii_category)"]
            direction TB
            CM1["basic / contact / financial / health / biometric / special_category → matching category viewer"]
            CM2["not_defined → masked; no viewer entitlement"]
            CM3["none / untagged → clear"]
        end
    end

    S2 --> OUT["Result: rows that pass the filter × columns as masked"]

    classDef accent stroke:#d97706,stroke-width:2px;
    class C accent;
```

## 2. Reading the picture

- **Gate 0 is outside this repository.** A schema grant does nothing until the same group has
  `USE CATALOG` from self-service. `grants|domain|traverse` declares the intended catalog grant,
  but it is out of the deploy scope (`<catalog>.*`) – the generated files in
  [self-service/](../self-service/) carry it instead.
- **Gate 1 is binary.** No matching role → `PERMISSION_DENIED`.
  - **contributor** matches the schema name and is granted on the schema, so every current and
    future table inherits it – the producer is never blocked by missing tags.
  - **silver-reader / gold-reader** (schema-driven) are granted on `<domain>_silver` /
    `<domain>_gold` by name, like the contributor.
  - **silver-reader / gold-reader** (tag-driven, disabled pending tag-driven rollout) are
    attached at **catalog level** and match governed tags: the object must itself carry **both**
    `aal_quality_tier` (`silver` or `gold`) **and** `aal_business_domain=<value>` (tags are not inherited for
    matching). A table matched on its own tags (e.g. outside its domain schema) gets `read` on the
    table plus `USE SCHEMA` on its parent, after the next deploy
    ([grant-policies.md](grant-policies.md)). Missing or wrong tags → no grant.
- **Gate 2 never grants.** Masks and filters are declared on the core and IDP catalog templates,
  then expanded by [uc_abac_config.py](../scripts/uc_abac_config.py) onto every declared schema.
  Deployment staging with `--discover-schemas` also includes existing undeclared schemas,
  excluding `information_schema`. No mask or filter is deployed on a catalog.
  Policies use `to: account users`. ABAC viewer groups
  (`OE-AAL-ADPDBX-<env>-abac-<entitlement>-viewer`) lift one mask or one filter on data the member
  can already `SELECT`. Holding a viewer group alone reads nothing.
- **One row filter per table.** UC applies a single row filter per table and user, so
  classification filters are disjoint. `pii_present=not_defined` fails closed through the
  `not_defined` filter (`data_classification` **or** `pii_present` is `not_defined`); the
  confidential filters exclude it. Other `pii_present` values are information-only.
- **Exemptions are environment-wide.** Every mask and classification filter exempts
  `OE-AAL-ADPDBX-<env>-contributor` (the GIAM parent containing the pipeline contributor groups)
  and that environment's Data Platform automation-wsadmin group. A contributor with a separate
  read grant on another domain or IDP is also exempt there. Exemption itself grants no access.
  Classification filters also exempt the environment's human users-wsadmin group, but PII masks
  do not. Each classified PII mask additionally lists only
  its corresponding `abac-pii-<category>-viewer` in `except`; `not_defined` has no viewer bypass.
- **Fail closed.** `not_defined` classification, or `pii_present=not_defined`, hides all rows
  for non-exempt principals. Tables with **no**
  classification tag are not matched – tag completeness is
  monitored centrally.

## 3. Effective access by role and tier

| Role | Matched by | silver | gold | ABAC applies |
| --- | --- | --- | --- | --- |
| contributor | schema name `<domain>_{silver,gold}` | USE + read + write + create | USE + read + write + create | **No**, through environment contributor parent membership |
| silver-reader | schema name `<domain>_silver`; tags `aal_quality_tier = silver` + `aal_business_domain=<value>` (disabled) | USE + read | — | Yes |
| gold-reader | schema name `<domain>_gold`; tags `aal_quality_tier = gold` + `aal_business_domain=<value>` (disabled) | — | USE + read | Yes |

`read` = `SELECT`, `EXECUTE`, `READ VOLUME`; `write` = `MODIFY`, `REFRESH`, `WRITE VOLUME`;
`create` = `CREATE TABLE`, `CREATE FUNCTION`, `CREATE MATERIALIZED VIEW`, `CREATE MODEL`,
`CREATE MODEL VERSION`, `CREATE VOLUME`.

Platform schemas retain their separate grant model, but carry the same tag-driven ABAC policies:

- `platform_governance` – hosts the ABAC UDFs; no domain role grants.
- `platform_compute` – `init_scripts` volume; `USE SCHEMA` + `READ VOLUME` for dedicated-access
  clusters (`grants|platform|compute*`). Masks / filters affect matching tables and columns, not volumes.

## 4. Contributor membership per environment

Because the environment contributor parent skips gate 2, its membership gives **clear-text
visibility wherever the member already has read access** in core or IDP (PII and strictly
confidential included). Outside dev, domain contributor membership is restricted to pipeline
identities. Automation-wsadmin membership also bypasses ABAC; human users-wsadmin membership
bypasses classification row filters only. Both must be tightly controlled.

```mermaid
flowchart LR
    subgraph DEV["dev"]
        SP1["pipeline SP"] --> C1["…-dev-domain-contributor<br/>exempt → clear data"]
        D1["developers"] -. allowed in dev .-> C1
    end
    subgraph HI["test · uat · prod"]
        SP2["pipeline SP<br/>exactly one per domain"] --> C2["…-env-domain-contributor<br/>nested in …-env-contributor"]
        H2["humans and consuming SPs"] --> R2["…-silver-reader / gold-reader<br/>+ abac-*-viewer → filtered and masked"]
        H2 -- never --x C2
    end

    classDef accent stroke:#d97706,stroke-width:2px;
    class C1,C2 accent;
```

| Environment | Contributor members | Everyone else |
| --- | --- | --- |
| dev | Pipeline SP, plus developers while building | silver-reader / gold-reader + viewer groups |
| test, uat, prod | Exactly one pipeline SP per domain | silver-reader / gold-reader + viewer groups |

- Clear-text reads in higher environments are attributable to pipeline identities nested in the
  environment contributor parent, automation wsadmins, and holders of matching viewer groups.
- Humans needing unmasked data in higher environments join an `abac-*-viewer` group on top of a
  reader role – grant and lift stay separately reviewable.
- Object ownership stays with the SP, so removing a developer never orphans objects.

## 5. Not active yet

| Item | Status |
| --- | --- |
| `reader` role (silver + gold) | Group template exists in [aal_domain_groups.yml](../configs/definitions/groups/aal_domain_groups.yml); no grant policy attaches it. |
| Row-scope filter (`aal_row_scope` = lob / segment / channel / brand / jurisdiction) | Defined but commented out in [filter_row_scope.yaml](../configs/definitions/policies/filters/filter_row_scope.yaml); waiting for additive row filters. |
