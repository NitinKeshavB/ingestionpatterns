# Phase 3 upgrades

Docs and reference material for aligning this Lakeflow framework with:

1. **Platform governed tags** (formerly vendored under `datagovernance/`)
2. **Legacy AIF connectors** (formerly vendored under `aif/`)

Those folders are **not** kept in this repo. Runtime tag enums live in
[`framework_lff_lib/lakeflow_framework/governance_tags.py`](../framework_lff_lib/lakeflow_framework/governance_tags.py).
Connector code for gaps is not built yet; this folder only tracks what remains.

| Doc | Purpose |
| --- | --- |
| [GOVERNANCE_TAGS.md](GOVERNANCE_TAGS.md) | How specs declare governed tags; keys, defaults, derived tags, legacy rename |
| [AIF_COVERAGE.md](AIF_COVERAGE.md) | AIF → Databricks connector matrix (ingest + egress); covered / partial / gap |
| [governed_tags_snapshot/](governed_tags_snapshot/) | Frozen copy of governed-tag allowed values for the drift test |

## Source of truth outside this repo

| Topic | External owner |
| --- | --- |
| Governed tag keys, allowed values, `ASSIGN` | Platform-services / `dbx-platform-governance` (not this repo) |
| ABAC policies, grants, masks, tag remediation | Same governance repo |
| Legacy AIF feeds, schedules, credentials | AIF / IDP ops (recover schedules from the cluster; do not re-vendor here) |

When platform changes allowed tag values, update `governed_tags_snapshot/` and
`governance_tags.py` together so `framework_tests/test_governance_tags.py` stays green.

## Lucid

- [Governance tags flow](https://lucid.app/lucidchart/94b4f9b3-d032-40f0-8e02-7d2b78203e51/edit)
- [AIF Phase 3 coverage](https://lucid.app/lucidchart/e8d5da20-f621-4d74-b6ae-6fc85d995b80/edit)

See also [framework_docs/ROADMAP.md](../framework_docs/ROADMAP.md) (Phase 3 section).
