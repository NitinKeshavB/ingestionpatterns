# Data-access roles and operating loop

**Status:** working reference; open questions kept visible.
Resolution of these roles at query time: [access-resolution.md](access-resolution.md).

GIAM pattern: `OE-AAL-ADPDBX-<dev|test|uat|prod>-<slug>-<role>` (65-character cap). `<slug>` is
the hyphenated business-domain name, abbreviated only where needed (`cntrct-uw`,
`corp-gov-risk-legal`, `shr-ref-geo`). The schema prefix is the same slug with hyphens replaced by
underscores (`billing-payments` → `billing_payments_silver`). Schema comments keep the full
display name.

Scope is the **core catalog role model** plus cross-domain ABAC viewer groups. Masks and
classification filters cover every core and IDP schema, including schemas discovered during deployment.

## Roles

Dual model per domain. **Schema-driven:** contributor, silver-reader and gold-reader are attached
to the domain schema `<slug>_{silver,gold}` by name. **Tag-driven:** silver-reader and gold-reader
are also attached at **catalog level** and match `aal_quality_tier` (`silver` / `gold`) **and**
`aal_business_domain=<value>`; these are commented out pending tag-driven rollout.

| Role | Who | Privilege | Boundary | GIAM suffix | Status |
| --- | --- | --- | --- | --- | --- |
| contributor | Pipeline SP; object owner on the domain schemas | `USE SCHEMA` + read + write + create | Grants stay within `<slug>_{silver,gold}`; environment parent membership bypasses ABAC wherever read access exists | `-contributor` | active |
| silver-reader | Domain analysts needing silver | `USE SCHEMA` + read | `<slug>_silver`; tag-driven `aal_quality_tier = silver` + `aal_business_domain=<value>` (disabled) | `-silver-reader` | active |
| gold-reader | Consumers of curated data (other domains, reporting) | `USE SCHEMA` + read | `<slug>_gold`; tag-driven `aal_quality_tier = gold` + `aal_business_domain=<value>` (disabled) | `-gold-reader` | active |
| reader | Humans / SPs inside the domain | `USE SCHEMA` + read | `<slug>_{silver,gold}` | `-reader` | group defined, **no grant policy** |
| quality developer | Data-quality developers | as reader | as reader | none – reuse reader | until a persist schema exists |
| steward | Governance | `USE` + `BROWSE` + `READ METADATA` + `APPLY TAG`; `SELECT` only for sampling | domain | not minted | open |

Do not invent further suffixes (`quality-developer`, `steward`, `curated-reader`, …) in the
generator. `curated-reader` was the pre-Entra name of `gold-reader`.

### ABAC viewer groups

Cross-domain entitlements `OE-AAL-ADPDBX-<env>-abac-<entitlement>-viewer`. Membership lifts a PII
mask (`pii-<category>`) or the classification gate (`dc-conf`, `dc-strconf`) on data the member can
already read. They grant **no** `SELECT` and need no `USE CATALOG`.

Each PII mask explicitly exempts its matching viewer group (`special_category` uses the
`pii-special-category` entitlement). Unclassified `not_defined` PII has no viewer entitlement.
Every mask and classification filter also exempts `OE-AAL-ADPDBX-<env>-contributor`, the GIAM
parent containing all pipeline contributor groups, and the environment's Data Platform
automation-wsadmin group. Classification filters also exempt the environment's human
users-wsadmin group; PII masks do not. Keep parent membership in GIAM; this repository neither
creates these parent groups nor manages nesting. Exemptions grant no data privileges.

### Request-access destinations

Each core business-domain schema sets `rfa_destinations` in the shared
[domain-layer template](../configs/definitions/catalogs/core/schemas/domain/domain_layer_schema.yml)
to a single URL:

```text
https://lrp.giam.allianz/en/?search=OE-AAL-ADPDBX-${env}-${domain_grp_slug}-${quality_tier}-reader
```

`domain_grp_slug` is the hyphenated GIAM slug (including abbreviations), not the underscored
UC `domain_slug`; `quality_tier` is `silver` or `gold`. `env` is the group environment
(`dev`, `test`, `uat`, `prp` or `prod`), not the workspace target name.
For example, production `billing_payments_gold` links to
[OE-AAL-ADPDBX-prod-billing-payments-gold-reader](https://lrp.giam.allianz/en/?search=OE-AAL-ADPDBX-prod-billing-payments-gold-reader).

Tier readers are the primary UC ABAC consumers. Contributor membership is known upfront and
managed within domain boundaries; contributor, untiered-reader and ABAC viewer links are not
included. The link does not grant access or bypass ABAC.

These are explicit schema metadata, not tag-matching policies: adding a tag to a table does not
attach a destination. Catalog-wide, IDP and table-specific destinations remain unmanaged.
The framework applies this metadata through `securable_modification_scopes`; preview deployment
with the relevant schema scope enabled before applying it.

### Subdomain and data-product tags

Subdomain tags are out of scope until the subdomains are finalised. `aal_data_product=<slug>` is
classification and Discovery metadata only; no grant matches it. A data product lives in its owner
domain's tier schema and is read through that domain's schema grants.

## Operating loop

1. **Central team owns the control plane:** governed tag keys / values and `ASSIGN` in self-service
   platform-services ([provisioning-order.md](provisioning-order.md#governed-tags-and-assign));
   grant policies and ABAC policies in this repo. Contributors never attach policies.
2. **Onboard a domain:** schemas from slug, GIAM groups, `USE CATALOG` via self-service, domain
   tag `aal_business_domain=<value>` (platform-services).
   By design, `ASSIGN` on this tag permits every allowed business-domain value, not just the
   assignee's own domain. Object ownership or `APPLY TAG` still limits where it can be applied;
   see the [assignment model](provisioning-order.md#business-domain-assignment-model).
3. **Produce:** the pipeline SP (contributor) creates objects in the domain schemas and owns them.
4. **Tag at create (delegated):** the contributor stamps tags it may assign (`aal_quality_tier`,
   `aal_business_domain`, `data_classification`, `aal_pii_category`, …). Contributor-read access
   to source schemas alone does not permit tagging them.
5. **Consume:** silver-reader / gold-reader by governed tags (quality tier + domain), intersected
   with ABAC; viewer groups
   lift masks / filters.
6. **Steward:** metadata, tagging, compliance; optional `SELECT` for sampling.
7. **Monitor (central):** tag completeness, illegal keys, drift, policy coverage. Remediate in Git,
   never with ad-hoc UI grants (they are revoked on the next run).
8. **Quality:** runs as reader until a dedicated write schema is approved.

## Open questions

| Topic | Agreed | Open |
| --- | --- | --- |
| Tagging | Contributor assigns operational tags at create. | Which keys are reserved to stewards (PII category, strict classification)? |
| Reader role | Group template exists. | Attach a grant policy or drop the suffix? |
| Quality persist schema | Quality developer consumes as reader. | None vs per-domain `_dq` vs shared workbench. |
| Steward grain and `SELECT` | Metadata + `APPLY TAG`. | Domain vs subdomain grain; `SELECT` by default or on request. |
