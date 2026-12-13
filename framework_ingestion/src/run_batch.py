"""Run COPY INTO or CTAS for tables whose raw table is not owned by Auto Loader.

Usage: run_batch.py --catalog <catalog> <spec.yaml> [<spec.yaml> ...]
"""

import argparse
from pathlib import Path

from pyspark.sql import SparkSession

from lakeflow_framework.config import validate_configs
from lakeflow_framework.pipeline.pipeline import assemble
from lakeflow_framework.support.logs import job_logging, statement_summary, step

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("specs", nargs="+", type=Path)
    args = parser.parse_args()
    log = job_logging("run_batch")
    log.info("catalog %s, specs %s", args.catalog, ", ".join(str(path) for path in args.specs))
    # batch_load is generated only for frozen copy_into/ctas methods.
    with step(log, "validate specs"):
        configs = validate_configs(args.specs, catalog=args.catalog, allow_frozen=True)
    spark = SparkSession.builder.getOrCreate()
    for config in configs:
        statements = assemble(config).batch_sql
        log.info(
            "%s: %d statement(s), method %s",
            config.pipeline_id,
            len(statements),
            config.load_method,
        )
        with step(log, f"batch {config.pipeline_id}"):
            for statement in statements:
                log.info("%s: %s", config.pipeline_id, statement_summary(statement))
                spark.sql(statement)
