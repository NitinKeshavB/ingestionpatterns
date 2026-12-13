"""Move the files a ``fail`` rule blocked into a ``_failed`` folder at the root of their volume.

Usage: park_failed_files.py --catalog <catalog> <pipeline_id> [<pipeline_id> ...]

Runs after refresh_pipeline in a generated job, whether the refresh succeeded or not: a blocked file
fails the update, and this still has to run. It first records the job's own update in the ledger if
the pipeline's event hook did not, then moves every blocked file (the ledger says FAILED, or the
pipeline's per-file table does) to ``<volume>/_failed/``. Auto Loader skips a folder that starts
with an underscore, so those files are never read again.
"""

import argparse

from pyspark.sql import SparkSession

from lakeflow_framework.jobs.failed_files import park_failed_files
from lakeflow_framework.jobs.load_catchup import catch_up_loads
from lakeflow_framework.support.logs import job_logging, step

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("pipelines", nargs="+")
    args = parser.parse_args()
    log = job_logging("park_failed_files")
    log.info("catalog %s, pipelines %s", args.catalog, ", ".join(args.pipelines))
    spark = SparkSession.builder.getOrCreate()
    try:
        with step(log, "record the ledger row if the pipeline hook did not"):
            written = catch_up_loads(
                spark, args.catalog, pipeline_ids=args.pipelines, keep_kind=True
            )
        log.info("recorded %d ledger row(s) the pipeline had not", written)
    except Exception:
        log.exception("could not record this run in the ledger; parking goes on")
    with step(log, "park blocked files"):
        parked = park_failed_files(spark, args.catalog, args.pipelines)
    for pipeline_id, moved in parked.items():
        log.info("%s: moved %d blocked file(s) to _failed", pipeline_id, len(moved))
        for path in moved:
            log.info("%s: parked %s", pipeline_id, path)
