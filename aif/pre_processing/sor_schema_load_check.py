#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
=============================================================================
SOR Schema Load Check
=============================================================================
Checks PROCESSING_FLAG in CTL_JOB_RUN for a given source (CTL_DESC).
Waits and retries until the status is COMPLETED or retries are exhausted.

Usage:
    spark-submit \
        --queue root.production.itmp \
        --executor-memory 4G --executor-cores 2 \
        sor_schema_load_check.py \
            --source PICS \
            --env prod \
            --wait_time 60 \
            --retries 10 \
            --conf_path /path/to/sor_schema_load_check.yaml

Arguments:
    --source      : Source name (e.g., PICS, TMF, TIM). Appended with '_PUB'
                    to match CTL_DESC in CTL_JOB table.
    --env         : Environment (dev, qa, uat, prod).
    --wait_time   : Wait time in seconds between retries (default: 60).
    --retries     : Maximum number of retries (default: 10).
    --conf_path   : Path to YAML config file (default: conf/sor_schema_load_check.yaml).
=============================================================================
"""

import argparse
import logging
import os
import sys
import time
from datetime import datetime

import yaml
from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s: [%(levelname)s]: %(name)s: %(message)s"
)

# Resolve config path relative to this script's location
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(SCRIPT_DIR, 'conf', 'sor_schema_load_check.yaml')


def load_config(config_path):
    """Load YAML configuration file."""
    if not os.path.exists(config_path):
        logger.error("Configuration file not found: {}".format(config_path))
        sys.exit(1)

    with open(config_path, 'r') as f:
        config = yaml.safe_load(f)

    logger.info("Loaded configuration from: {}".format(config_path))
    return config


def get_password(sc, credential_file, pwd_alias):
    """Retrieve password from JCEKS credential store on ABFS/HDFS."""
    hadoop_conf = sc._jsc.hadoopConfiguration()
    hadoop_conf.set("hadoop.security.credential.provider.path", credential_file)
    result = hadoop_conf.getPassword(pwd_alias)
    if result is None:
        raise ValueError("Could not retrieve password for alias: {}".format(pwd_alias))
    return ''.join(list(map(lambda x: x, result)))


def build_jdbc_url(db_config, password):
    """Build JDBC connection URL from config."""
    conn_string = (
        "jdbc:sqlserver://{host}:{port};"
        "database={db_name};"
        "{conn_parameters}"
        "user={user};"
        "password={password};"
    ).format(
        host=db_config['db_host'],
        port=db_config['db_port'],
        db_name=db_config['db_name'],
        conn_parameters=db_config.get('conn_parameters', ''),
        user=db_config['db_user'],
        password=password
    )
    return conn_string


def check_proc_flag(spark, jdbc_url, driver, ctl_desc,run_date, db_name):
    """
    Query CTL_JOB_RUN joined with CTL_JOB for the given CTL_DESC.
    Checks if PROCESSING_FLAG is 'COMPLETED' for the latest run on current date.

    Returns:
        (bool, str) - (is_completed, current_flag_value)
    """
    query = """
    (SELECT TOP 1
        JOB.CTL_DESC,
        RUN.PROCESSING_FLAG,
        RUN.CURR_BUS_DT,
        RUN.JOB_START_TS,
        RUN.JOB_END_TS
     FROM {db_name}.dbo.CTL_JOB_RUN RUN
     INNER JOIN {db_name}.dbo.CTL_JOB JOB
        ON RUN.SRCE_SYS_ID = JOB.SRCE_SYS_ID
     WHERE JOB.CTL_DESC = '{ctl_desc}'
       AND CAST(RUN.CURR_BUS_DT AS DATE) = CAST('{run_date}' AS DATE)
     ORDER BY RUN.JOB_START_TS DESC
    ) AS proc_check
    """.format(db_name=db_name, ctl_desc=ctl_desc, run_date=run_date)

    logger.info("Querying for CTL_DESC='{}' on today's date".format(ctl_desc))

    try:
        df = spark.read.format("jdbc") \
            .option("url", jdbc_url) \
            .option("dbtable", query) \
            .option("driver", driver) \
            .load()

        if df.count() == 0:
            logger.warning("No record found for CTL_DESC='{}' on today's date.".format(ctl_desc))
            return False, None

        row = df.first()
        proc_flag = str(row['PROCESSING_FLAG']).strip() if row['PROCESSING_FLAG'] else ''
        logger.info("PROCESSING_FLAG='{}' for CTL_DESC='{}'".format(proc_flag, ctl_desc))

        return proc_flag.upper() == 'COMPLETED', proc_flag

    except Exception as e:
        logger.error("Error executing query: {}".format(str(e)))
        return False, None


def parse_args():
    """Parse command line arguments."""
    parser = argparse.ArgumentParser(
        description="SOR Schema Load Check - validates PROCESSING_FLAG status in CTL_JOB_RUN"
    )
    parser.add_argument(
        '--source',
        required=True,
        help="Source name for CTL_DESC (e.g., PICS, TMF, TIM). Will be appended with '_PUB'."
    )
    parser.add_argument(
        '--env',
        required=True,
        choices=['dev', 'qa', 'uat', 'prod'],
        help="Target environment (dev, qa, uat, prod)."
    )
    parser.add_argument(
        '--wait_time',
        type=int,
        required=True,
        help="Wait time in seconds between retries."
    )
    parser.add_argument(
        '--retries',
        type=int,
        required=True,
        help="Maximum number of retries."
    )
    parser.add_argument(
        '--conf_file',
        required=True,
        help="Path to YAML config file."
    )
    parser.add_argument(
        '--run_date',
        required=True,
        help="execution date"
    )
    return parser.parse_args()


def main():
    args = parse_args()

    logger.info("=" * 70)
    logger.info("SOR Schema Load Check - START")
    logger.info("=" * 70)
    logger.info("Source     : {}".format(args.source))
    logger.info("Environment: {}".format(args.env))
    logger.info("Wait time  : {} seconds".format(args.wait_time))
    logger.info("Max retries: {}".format(args.retries))
    logger.info("Date       : {}".format(datetime.now().strftime('%Y-%m-%d')))
    logger.info("=" * 70)

    # Load configuration
    config = load_config(args.conf_file)

    # Get environment-specific DB config
    db_config = config.get('database', {}).get(args.env)
    if db_config is None:
        logger.error("No database configuration found for environment '{}'.".format(args.env))
        sys.exit(1)

    # Build CTL_DESC from source + suffix
    suffix = config.get('ctl_desc_suffix', '_PUB')
    ctl_desc = "{}{}".format(args.source.upper(), suffix)
    logger.info("CTL_DESC value: '{}'".format(ctl_desc))
    
    run_date = args.run_date
    logger.info("Execution run_date : '{}'".format(run_date))    

    # Initialize Spark
    spark = SparkSession.builder \
        .appName("SOR_Schema_Load_Check_{}_{}".format(args.source.upper(), args.env)) \
        .enableHiveSupport() \
        .getOrCreate()

    sc = spark.sparkContext
    sc.setLogLevel("WARN")
    logger.info("Spark App ID: {}".format(sc.applicationId))

    try:
        # Get DB password from credential store
        credential_file = db_config['credential_file']
        pwd_alias = db_config['db_pwd']
        password = get_password(sc, credential_file, pwd_alias)
        logger.info("Database password retrieved successfully.")

        # Build JDBC URL
        jdbc_url = build_jdbc_url(db_config, password)
        driver = db_config.get('driver', 'com.microsoft.sqlserver.jdbc.SQLServerDriver')
        db_name = db_config['db_name']

        logger.info("Connecting to: {}:{}/{}".format(
            db_config['db_host'], db_config['db_port'], db_name
        ))

        # Retry loop
        for attempt in range(1, args.retries + 1):
            logger.info("-" * 50)
            logger.info("Attempt {}/{}".format(attempt, args.retries))
            logger.info("-" * 50)

            is_completed, current_flag = check_proc_flag(
                spark, jdbc_url, driver, ctl_desc, run_date, db_name
            )

            if is_completed:
                logger.info("=" * 70)
                logger.info("SUCCESS: PROCESSING_FLAG is 'COMPLETED' for CTL_DESC='{}' on {}.".format(
                    ctl_desc, datetime.now().strftime('%Y-%m-%d')
                ))
                logger.info("SOR Schema Load Check - COMPLETED SUCCESSFULLY")
                logger.info("=" * 70)
                sys.exit(0)

            if current_flag:
                logger.info("Current PROCESSING_FLAG='{}'. Expected 'COMPLETED'.".format(current_flag))
            else:
                logger.info("No matching record found yet.")

            if attempt < args.retries:
                logger.info("Waiting {} seconds before next retry...".format(args.wait_time))
                time.sleep(args.wait_time)

        # All retries exhausted
        logger.error("=" * 70)
        logger.error("FAILED: PROCESSING_FLAG is NOT 'COMPLETED' for CTL_DESC='{}' after {} retries.".format(
            ctl_desc, args.retries
        ))
        logger.error("Total wait time: {} seconds".format(args.wait_time * args.retries))
        logger.error("SOR Schema Load Check - FAILED")
        logger.error("=" * 70)
        sys.exit(1)

    except Exception as e:
        logger.error("Unexpected error: {}".format(str(e)))
        import traceback
        traceback.print_exc()
        sys.exit(1)

    finally:
        spark.stop()
        logger.info("Spark session stopped.")


if __name__ == '__main__':
    main()
