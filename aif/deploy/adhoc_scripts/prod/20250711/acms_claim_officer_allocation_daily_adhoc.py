#!/bin/python
#####################################################
# File Name: acms_claim_officer_allocation_daily_adhoc.py
# Type: Pyspark
# Purpose: Consolidated script to alter the table
# definitions in the given layer.
# Created: 5/05/2025
# Last Updated: 5/05/2025
# Author: Pramod Pamerla
#####################################################
from pyspark.sql import SparkSession
import argparse
import traceback
import subprocess
import json
from pyspark.sql.functions import *

def main():
    # Initialize Spark session
    spark = SparkSession.builder \
        .appName("acms_claim_officer_allocation_daily_adhoc") \
        .enableHiveSupport() \
        .getOrCreate()
    
    # Argument parsing
    parser = argparse.ArgumentParser()
    requiredNamed = parser.add_argument_group('required named arguments')
    requiredNamed.add_argument('--env', help='Provide environment [DEV, QA, PRD, UAT]', required=True)
    args = parser.parse_args()
    
    # Environment setup
    env = args.env.lower()
    env_first = env[0:1].lower()
    
    # Logger setup
    log4jLogger = spark.sparkContext._jvm.org.apache.log4j
    app_logger = log4jLogger.LogManager.getLogger(__name__)
    
    # Set Hive configuration for dynamic partitioning
    spark.sql("SET hive.exec.dynamic.partition.mode=nonstrict")
    
    # Modify lake table paths
    lak_folder = f"abfs://storagefs@idpdl{env}1.dfs.core.windows.net/data/{env}/gi/storage/retention/lake/{env_first}_gi_lak_acms/acms_claim_officer_allocation_daily/"
    lak_backuptbl_folder = f"abfs://storagefs@idpdl{env}1.dfs.core.windows.net/data/{env}/gi/storage/retention/lake/{env_first}_gi_lak_acms/acms_claim_officer_allocation_daily_backupTabJuly2025/"
    
    try:
        # Create backup table
        lak_backuptbl_query = (
            f"CREATE EXTERNAL TABLE IF NOT EXISTS {env_first}_gi_lak_acms.acms_claim_officer_allocation_daily_backupTabJuly2025 "
            "(claim_number STRING, claim_type STRING, claim_status STRING, current_claim_officer_code STRING, current_claim_officer_name STRING, "
            "claim_sub_type STRING, insured_email_add STRING, linked_claim_number STRING, acms_catastrophe_code STRING, recovery_flag INT, "
            "lodgement_channel STRING, notifier_type STRING, notifier_email STRING, who_received_notifications STRING, insd_phone_no STRING, "
            "westpac_historical_claim STRING, file_name STRING, access_time STRING, modified_time STRING, load_dt STRING) PARTITIONED BY (src_ts STRING) "
            f"STORED AS PARQUET LOCATION \"{lak_backuptbl_folder}\""
        )

        spark.sql(lak_backuptbl_query)

        # Copy data to backup table
        lak_copy_to_backuptbl = (
            f"INSERT INTO {env_first}_gi_lak_acms.acms_claim_officer_allocation_daily_backupTabJuly2025 PARTITION (src_ts) "
            f"SELECT * FROM {env_first}_gi_lak_acms.acms_claim_officer_allocation_daily"
        )

        spark.sql(lak_copy_to_backuptbl)

    except Exception as e:
        print("Error during backup table creation and data copy:")
        traceback.print_exc()
        raise

    try:
        # Create new table with updated schema
        lak_new_query = (
            f"CREATE EXTERNAL TABLE IF NOT EXISTS {env_first}_gi_lak_acms.acms_claim_officer_allocation_daily "
            "(claim_number STRING, claim_type STRING, claim_status STRING, current_claim_officer_code STRING, current_claim_officer_name STRING, "
            "claim_sub_type STRING, insured_email_add STRING, linked_claim_number STRING, acms_catastrophe_code STRING, recovery_flag INT, "
            "lodgement_channel STRING, notifier_type STRING, notifier_email STRING, who_received_notifications STRING, insd_phone_no STRING, "
            "westpac_historical_claim STRING, authorised_party_appointed STRING, authorised_party_type STRING, claim_complexity_rating STRING, "
            "file_name STRING, access_time STRING, modified_time STRING, load_dt STRING) PARTITIONED BY (src_ts STRING) "
            f"STORED AS PARQUET LOCATION \"{lak_folder}\""
        )

        lak_copy_to_new = (
            f"INSERT INTO {env_first}_gi_lak_acms.acms_claim_officer_allocation_daily PARTITION (src_ts) "
            f"SELECT claim_number, claim_type, claim_status, current_claim_officer_code, current_claim_officer_name, claim_sub_type, insured_email_add, "
            "linked_claim_number, acms_catastrophe_code, recovery_flag, lodgement_channel, notifier_type, notifier_email, who_received_notifications, "
            "insd_phone_no, westpac_historical_claim, NULL, NULL, NULL, file_name, access_time, modified_time, load_dt, src_ts FROM "
            f"{env_first}_gi_lak_acms.acms_claim_officer_allocation_daily_backupTabJuly2025"
        )

        # Count records from original and backup tables
        lak_claim_orig_data = spark.read.table(f"{env_first}_gi_lak_acms.acms_claim_officer_allocation_daily")
        lak_claim_data_backup = spark.read.table(f"{env_first}_gi_lak_acms.acms_claim_officer_allocation_daily_backupTabJuly2025")

        lak_claim_orig_count = lak_claim_orig_data.count()
        lak_claim_backup_count = lak_claim_data_backup.count()

        # If counts match, proceed with schema update
        if lak_claim_orig_count == lak_claim_backup_count:
            app_logger.info("Lake: Backup table creation is a success!")
            spark.sql(f"DROP TABLE {env_first}_gi_lak_acms.acms_claim_officer_allocation_daily")

            # Create new table and copy data
            spark.sql(lak_new_query)
            spark.sql(lak_copy_to_new)
            app_logger.info("Lake: Lake table with new schema creation is a success!")
        else:
            print("Lake: Backup table creation failed, hence exiting!")
            raise RuntimeError("Backup table creation failed")

    except Exception as e:
        print("Error during lake table modification:")
        traceback.print_exc()
        raise

if __name__ == '__main__':
    main()
