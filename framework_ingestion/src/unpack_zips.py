"""Extract the zips waiting for a job's tables, before its pipeline reads the files.

Usage: unpack_zips.py --catalog <catalog> --run-id <job run id> <pipeline_id> [<pipeline_id> ...]

Runs before refresh_pipeline in a generated job whose tables receive zips. Each zip a table's
``zip.glob`` matches in ``<volume>/<zip.folder>/`` is extracted into ``<raw_path>/<grain>/`` and
moved to ``<volume>/_archive/<grain>/``, or moved to ``<volume>/_failed/<grain>/`` when it cannot
be taken. Every zip gets a ledger_detail row. When zips failed and none was taken the task fails,
so the pipeline does not run; otherwise reconcile_zips fails the job after the pipeline.
"""

import argparse

from pyspark.sql import SparkSession

from lakeflow_framework.jobs.backfill import load_config
from lakeflow_framework.landing.zip_ingest import unpack_zips
from lakeflow_framework.support.logs import job_logging, step

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("pipelines", nargs="+")
    args = parser.parse_args()
    log = job_logging("unpack_zips")
    log.info(
        "catalog %s, run %s, pipelines %s", args.catalog, args.run_id, ", ".join(args.pipelines)
    )
    spark = SparkSession.builder.getOrCreate()
    with step(log, "load table specs"):
        configs = [load_config(spark, args.catalog, pipeline_id) for pipeline_id in args.pipelines]
    with step(log, "unpack deliveries"):
        outcomes = unpack_zips(spark, args.catalog, configs, run_id=args.run_id)
    log.info("unpack: %d delivery row(s) recorded", len(outcomes))
