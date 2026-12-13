# Governance tags in the spec

Editable diagram: [Governance tags flow (Lucid)](https://lucid.app/lucidchart/94b4f9b3-d032-40f0-8e02-7d2b78203e51/edit).

Table specs declare Unity Catalog **governed tags** under `governance:`. Keys and allowed values match the platform governance repo (`dbx-platform-governance` / platform-services). This repo does not vendor that project.

In-repo snapshot for drift tests: [governed_tags_snapshot/](governed_tags_snapshot/). Runtime enums: `lakeflow_framework/governance_tags.py`. `framework_tests/test_governance_tags.py` fails when the module drifts from the snapshot.

Framework-owned fields that governance does not define (`domain`, `owner`, `layer`, `team`, `pipeline_id`, …) stay outside `governance:` and are unchanged.

## Spec shape

```yaml
governance:
  data_classification: internal   # required
  pii_present: "true"             # required; quote true/false
  retention_class: regulatory_7y  # optional → default not_defined
  aal_backup_policy: daily        # optional → default not_defined
  aal_business_domain: finance    # optional; defaults from source domain when allowed
  data_residency: au              # optional → default au

raw_to_bronze:
  columns:
    - { name: email, type: string, aal_pii_category: contact }
```

### Required

| Key | Allowed values |
| --- | --- |
| `data_classification` | `not_defined`, `internal`, `public`, `confidential`, `strictly_confidential` |
| `pii_present` | `not_defined`, `false`, `true` |

### Optional (defaults shown)

| Key | Default |
| --- | --- |
| `retention_class` | `not_defined` |
| `aal_backup_policy` | `not_defined` |
| `aal_business_domain` | from source `domain` when that slug is allowed |
| `data_availability` / `data_integrity` / `cif_flag` / `aal_cif_category` / `regulatory_scope` | `not_defined` |
| `data_residency` | `au` |
| `data_owner` / `cost_center` / `aal_owning_oe` | unset (free text) |

### Derived (do not set in the spec)

| Key | Source |
| --- | --- |
| `aal_source_system` | `source_system` |
| `aal_quality_tier` | layer: `raw` → `raw`; `bronze` and `quarantine` → `bronze`; `silver` / `gold` unchanged |
| `aal_environment` | bundle target (`dev`, `test`, `preprod`, `prod`, …) |

Landing-layer remediation in the governance observability bundle also expects `aal_source_system`, `data_classification`, `pii_present`, `aal_quality_tier`, `aal_backup_policy`, and `retention_class` on raw/bronze/quarantine tables.

## Columns

- Column `classification` is removed (governance has no column-level classification tag).
- Use `aal_pii_category`: `none` | `basic` | `contact` | `financial` | `health` | `biometric` | `special_category` | `not_defined`.
- Omitted: defaults to `none` when `pii_present` is `"false"`, else `not_defined` (fail-closed for ABAC masks).
- Validation rejects `pii_present: "false"` when any column has a category other than `none`.

## How tags reach Unity Catalog

```text
spec governance:  →  validate (config.py)  →  registry rows / v_tables.governance_tags
                                              →  unity.py SET TAGS (parked: APPLY_TAGS=False)
                                              →  ABAC filters and masks in the governance repo
```

Schema-level `aal_source_system` and `aal_quality_tier` are owned by the governance repo; the framework never SET/UNSET those on schemas.

## Legacy rename

| Old | New |
| --- | --- |
| `data:` | `governance:` |
| `classification: highly_confidential` | `data_classification: strictly_confidential` |
| `classification: internal` / `confidential` | same under `data_classification` |
| `pii: [pii_basic]` | `pii_present: "true"` + column `aal_pii_category: basic` |
| `pii_finance` | `financial` |
| `pii_health` | `health` |
| `pii_biometric` | `biometric` |
| `pii_personal` | `contact` (review with owners) |

`scripts/migrate_governance_tags.py` rewrote existing specs. Authors of new specs must use `governance:` only; the old keys are refused with a rename message.

## Future ontologies

`v_tables.governance_tags` is a map of every governed tag on the table. Ontology tooling can read that column without hard-coding each key. Specs remain the authoring source of truth for assignments that pipelines own.
