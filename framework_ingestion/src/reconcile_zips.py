"""Check every zipped file's recon against what the pipeline read, and fail the job on a mismatch.

Usage: reconcile_zips.py --catalog <catalog> --run-id <job run id> <pipeline_id> [<pipeline_id> ...]

Runs after refresh_pipeline (and park_failed_files) in a generated job whose tables receive zips,
whether they succeeded or not. Each file this run extracted gets a ledger_detail row with its
control count and sum beside the rows read; a zip set to ``block_zip`` with any failed file has all
its files taken out of bronze and quarantine. The task fails when any zip of the run failed,
including one the unpack task already failed.
"""

import argparse

from pyspark.sql import SparkSession

from lakeflow_framework.jobs.backfill import load_config
from lakeflow_framework.landing.zip_ingest import reconcile_zips
from lakeflow_framework.support.logs import job_logging, step

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("pipelines", nargs="+")
    args = parser.parse_args()
    log = job_logging("reconcile_zips")
    log.info(
        "catalog %s, run %s, pipelines %s", args.catalog, args.run_id, ", ".join(args.pipelines)
    )
    spark = SparkSession.builder.getOrCreate()
    with step(log, "load table specs"):
        configs = [load_config(spark, args.catalog, pipeline_id) for pipeline_id in args.pipelines]
    with step(log, "reconcile deliveries"):
        written = reconcile_zips(spark, args.catalog, configs, run_id=args.run_id)
    log.info("recon: %d ledger row(s) recorded", len(written))
