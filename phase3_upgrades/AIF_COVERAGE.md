# AIF connector coverage (Phase 3 gaps)

Editable diagram: [AIF coverage Phase 3 (Lucid)](https://lucid.app/lucidchart/e8d5da20-f621-4d74-b6ae-6fc85d995b80/edit).

AIF is the legacy Hadoop/Oozie ingestion framework. It is **not** vendored in this repo. This document maps each AIF connector to the Databricks Lakeflow framework status. **Phase 3** is documenting and prioritising gaps; connector code is not built here.

Inventory was taken from a one-time copy of AIF (prod feed CSVs, drivers, module READMEs). Feed row counts are approximate prod CSV rows (many tables have both full and incremental rows). For feed-level migration, use the external AIF repo / ops archives — do not re-add AIF here.

## Coverage matrix

| AIF area | Direction | Approx. prod rows | Source systems (examples) | Framework status | Proposed approach | Priority |
| --- | --- | ---: | --- | --- | --- | --- |
| SQL Server (jTDS / MS JDBC) | ingest | ~3,470 | CTP CAM/CARA/PIMS; WC TIM/TMF/PICS/UNDR/VWA/bSMART; Verint SQL; eWFM; Avaya; Aptean | **partial** | Lakeflow Connect / JDBC `database` + `fetch`. Gap: NTLM/domain auth (jTDS `useNTLMv2`) | P1 |
| Azure SQL | ingest | ~25 | Aptean Respond | **covered** | Lakeflow Connect `azure_sql`. Confirm Entra auth | P2 |
| Oracle (ojdbc8) | ingest | ~1,949 | GDW/ITMP, AURA ABR/MI, NetReins | **partial** | Connect `oracle`. Gaps: delivery-ID `incremental-scd` (`ETL_LD_DLVRY`), ITMP batch control | P1 |
| DB2 (db2jcc) | ingest | ~1,105 | DWH/Polisy, Cyclone, Westpac, WebRaters, REP, PCS, BPM, FSI, … | **partial** | JDBC `db2` driver jar on platform volume. Gaps: SSL truststore, Julian watermark, `split_column` parallelism | P1 |
| PostgreSQL (pgjdbc) | ingest | ~70 | WebRaters, CNG, CEV, CPM, FNOL, eLife, IVR | **partial** | Connect `postgresql`. Gap: AWS RDS IAM token auth | P2 |
| Files (MQ-FTE / ACMS / CIFS) | ingest | ~1,462 | ACMS, reference uploads, SAS/Cognos, ARM, CCM, bSMART, UCM, sanctions, WPC, Adobe, ITMP SAP/BEF | **partial** | `sftp_files` / volume Auto Loader: csv, text, fixed_width, control, `.OK`, zip covered. Gaps: **XML**, on-prem share → volume landing, file-name timestamp watermark, encoding detection, multi-file merge | P1 |
| REST API | ingest | ~287 | Verint (88), Cognigy (6), LiveAgent (6), Salesforce (7) | **gap** | Salesforce → Lakeflow Connect managed connector. Others → Python custom data source or `fetch` connector (`api` kind) | P1 |
| Kafka (Confluent) | ingest | 1 topic → 6 tables | NRT claims | **gap** | Streaming table + Kafka source; checkpoints; schema dic | P2 |
| Azure Blob + PGP | ingest/egress | ~32 | Adobe Campaign pull (9); OneMarketing push (23) | **gap** | Pull: `cloud_files` (MVP rejects) or Blob fetch + PGP decrypt into volume. Push: egress job | P2 |
| File export (MQ-FTE) | egress | ~434 | bSMART, Adobe, ASIC, HSBC/NAB, SAP, PeopleSoft, Polisy, MCX, GSSS, … | **gap** | New egress kind: query → CSV/TXT on volume/share + `.trg` | P1 |
| DB2 export | egress | 5 | DWH.POLICY_DISCOUNT, abs_policy_offers | **gap** | JDBC write + MERGE, PK/not-null gate, GRANT | P3 |
| Pre-processing | prep | — | bSMART unzip/encoding, CARA unzip, Cognos SLA, `CTL_JOB_RUN` gate | **gap** | Job tasks before unpack / refresh | P2 |
| Post-processing | egress | — | Sanctions zip+MD5, PIMS CTP extracts, email attachments | **gap** | Post-delivery jobs | P3 |

## Cross-cutting gaps

| Topic | AIF today | Databricks approach |
| --- | --- | --- |
| Credentials | JCEKS | Secret scopes; never bake headers into YAML |
| Non-prod masking (M/H/D/J) | `mask_columns` in feed CSVs | Column `aal_pii_category` + UC masks (`mask_pii_categories.yaml`) |
| Auditing | AIFMeta CSV per feed | `load_ledger` / `ledger_detail` / `framework_runs` |
| Schedules | Oozie (coordinator definitions **missing from repo**) | Recover cron from cluster; map to delivery `schedule` |
| Hard-coded secrets | AIF Salesforce prod connection YAML had Basic-auth headers in clear text | Rotate; move to secret scope; treat as incident |

## What Phase 1 already covers (do not rebuild)

- File landing: SFTP / SharePoint `fetch`, volume Auto Loader, control files, `.OK`, zip unpack/recon
- Database: SQL Server, Azure SQL, PostgreSQL, MySQL, Oracle (Lakeflow Connect); DB2/JDBC jar path
- Spec-driven quality rules, quarantine, registry, ownership

## Phase 3 workstreams (documentation only until funded)

1. **Auth parity** — NTLM SQL Server, RDS IAM Postgres, DB2 truststores.
2. **API + Kafka connectors** — Verint/Cognigy/LiveAgent fetch; Confluent streaming table pattern.
3. **File landing from on-prem** — MQ-FTE/ACMS/CIFS → UC volumes; XML format; file-name watermark.
4. **Egress framework** — file export + triggers; Blob+PGP push; DB2 MERGE export.
5. **ITMP / Oracle SCD** — delivery-ID incremental; batch control tables.
6. **Governance seeding** — map AIF `mask_columns` / `lob` / `subject_area` into `governance:` and `aal_pii_category` on migrated specs.

## Status legend

- **covered** — example specs under `framework_spec_examples/connections/` and registered connectors.
- **partial** — connector exists; listed capability gaps remain.
- **gap** — no framework kind/connector yet; listed in Phase 3.
