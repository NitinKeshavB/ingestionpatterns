# lakeflow_framework

Config-driven ingestion for Databricks Lakeflow on Python 3.11 or 3.12. Pin this wheel and supply YAML: a `source.yaml` per source system and a spec per table. The package validates them, generates the pipelines, jobs, and maps, and builds each pipeline's datasets.

```mermaid
flowchart LR
  source["source: sources · generate · scaffold"] --> pipeline["pipeline: graph · quality · load"]
  landing["landing: zip_ingest · volume_listing"] --> pipeline
  pipeline --> hook["pipeline_metrics event hook"]
  hook --> ledger["load_ledger / ledger_detail"]
  registry["registry: registry · metadata · unity"] --> meta["framework_meta DDL + views"]
  jobs["jobs: runs · backfill · failed_files · infer_columns"] --> ledger
```

The package is grouped by subject. `source/` reads specs and writes the job. `landing/` lists the volume and unpacks zips. `pipeline/` builds bronze. `jobs/` is backfill, parked files, inferred columns, and run history. `registry/` writes `framework_meta`. `connectors/` is what `generate` calls for a source that sets `fetch`: SFTP and SharePoint copy files into the volume, Lakeflow Connect writes SQL Server, Azure SQL, PostgreSQL, MySQL, and Oracle straight into bronze, and JDBC, including DB2, writes bronze from a wheel task. `curation/` maps projects. Silver and gold transforms are parked. `support/` is names, logging, and Spark type checks. `config.py`, `cli.py`, and `ingestion.py` stay at the package root.

Data model and view usage: [root README](../README.md#framework_meta-data-model) · [Lucid ERD](https://lucid.app/lucidchart/4713f75e-9ce7-407b-a31c-5444a17b9ec9/edit).

```python
from lakeflow_framework import build_pipelines

build_pipelines(["billing_invoices", "billing_credits"])
```

Generated pipeline files contain one `build_pipelines` call per delivery, so the registry is read once. `build_pipeline("billing_invoices")` remains the single-table call. Nobody writes these by hand. The package also exports `validate_configs`, `PipelineConfig`, `ConfigValidationError`, `MetadataNotFound`, and `LoadMethod` (the load method names).

```bash
lakeflow-framework generate framework_ingestion [--check]  # specs to pipelines, jobs, SOURCE_MAP.md
lakeflow-framework validate <files-or-folders> [--catalog <catalog>]  # check specs; no cluster
lakeflow-framework new-source <bundle> <domain> <source_system> --owner <email> [--kind] [--delivery]
lakeflow-framework new-table <bundle> <domain> <source_system> <table> [--requested-by] [--delivery]
lakeflow-framework expand <spec.yaml> --catalog <catalog> [--out <folder>]  # the pipeline as .py and .sql
lakeflow-framework check-rules <bundle> --warehouse <id> [--profile] [--catalog]  # rules on a warehouse
lakeflow-framework projects generate framework_curation --sources <ingestion folder> [--check]
lakeflow-framework projects new framework_curation --domain <d> --project <p> --owner <email>
lakeflow-framework apply-metadata <spec files> --catalog <catalog>  # column comments; needs Spark
lakeflow-framework batch-sql <spec files> --pipeline <id>  # COPY INTO / CTAS SQL (frozen methods)
```

`./run.sh` in the repository root wraps these. `databricks bundle deploy` builds this package; jobs reference `dist/*.whl`, and pipelines the wheel the deploy uploads. The repository overview is the root `README.md`, and every YAML contract is in `framework_docs/README.md`.
