import os
import sys
import yaml
import argparse
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from src.utils.df_utils import *
from src.aif.itmp_batch_meta import *
from src.aif.itmp_process_meta import *
from src.utils.Storage import AzureStorage


def argument_parser() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description='Provide the necessary arguments. See the example below',
                                     epilog='Usage example: \n python batchTable1.py --wfId <workflow ID> --sTime <Start time of workflow> --status <Status of Workflow>')
    parser.add_argument('--conf_file', required=True, help='Configuration file path')
    parser.add_argument('--batch', action="store_true", help='Flag to indicate batch process')
    parser.add_argument('--process', action="store_true", help='Flag to indicate process')
    parser.add_argument('--start', action="store_true", help='Flag to indicate start of process')
    parser.add_argument('--env', default="DEV", help='Environment')
    parser.add_argument('--wfId', required=True, help='Workflow ID')
    parser.add_argument('--status', default="RUNNING", help='Status of Workflow')
    parser.add_argument('--bundle', default="HUB", help='Bundle')
    parser.add_argument('--domain', default="Person", help='Domain')
    parser.add_argument('--appId', default="", help='Application ID')
    parser.add_argument('--source', default="Lake", help='Source')
    parser.add_argument('--table', default="", help='Table name')
    parser.add_argument('--error', default="", help='Error message')
    parser.add_argument('--storage_conf', required=True, help='Storage configuration yaml file [/user/xyz/abc.yml]')
    return parser.parse_args()


def create_path(storage: AzureStorage, table_path: str) -> None:
    path = storage.hadoopjvm.fs.Path
    fs = storage.hadoopfs
    if not fs.exists(path(table_path)):
        fs.mkdirs(path(table_path))


def create_table(spark: SparkSession, path: str, database: str, table_name: str, schema: str) -> None:
    create_path(AzureStorage.get_storage_instance(), path)
    spark.sql(f"CREATE EXTERNAL TABLE IF NOT EXISTS {database}.{table_name} ({schema}) "
              f"ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE LOCATION '{path}'")


def save_batch_table(spark: SparkSession, properties: dict, wfId: str, env: str, bundle: str, domain: str, appId: str,
                     status: str, source: str, start: bool) -> None:
    create_table(spark, properties[env]["itmp_batch_path"], properties[env]["itmp_database"], "itmp_etl_meta",
                 "batch_bundle string, source string, domain string, gdw_delivery_ids string, "
                 "total_refreshed_tables int, total_failed_tables int, job_start_datetime timestamp, "
                 "job_end_datetime timestamp, job_status string, job_id string, application_id string")

    file_name = f"{properties[env]['itmp_batch_path']}/{properties[env]['lob']}_ingestion_metadata_{wfId}"
    meta_file = f"{file_name}_{'start' if start else 'stop'}.csv"

    if start:
        sTime = date_time_now()
        eTime = ""
    else:
        df = spark.read.csv(f"{file_name}_start.csv")
        sTime = df.select(col('_c6')).collect()[0]['_c6']
        eTime = date_time_now()

    meta_wb = write_to_hdfs(meta_file)
    itmp_batch_meta = ITMPBatchMeta(bundle, source, domain, "", 0, 0, sTime, eTime, status, wfId, appId)
    itmp_write(meta_wb, itmp_batch_meta)
    log_info(f"itmp_meta1.job_status  : {itmp_batch_meta.job_status}")
    meta_wb.stdin.close()
    meta_wb.wait()


def save_process_table(spark: SparkSession, properties: dict, wfId: str, env: str, tableName: str, appId: str,
                       status: str, error: str, start: bool) -> None:
    create_table(spark, properties[env]["itmp_process_path"], properties[env]["itmp_database"], "itmp_etl_process",
                 "job_id string, process_name string, process_start_datetime timestamp, process_end_datetime timestamp, "
                 "process_status string, failure_reason string, application_id string")

    file_name = f"{properties[env]['itmp_process_path']}/{properties[env]['lob']}_ingestion_metadata_{wfId}_{tableName}"
    meta_file = f"{file_name}_{'start' if start else 'stop'}.csv"

    if start:
        sTime = date_time_now()
        eTime = ""
    else:
        df = spark.read.csv(f"{file_name}_start.csv")
        sTime = df.select(col('_c2')).collect()[0]['_c2']
        eTime = date_time_now()
        status = "SUCCESS" if status == "null" else "FAILED"

    meta_wb = write_to_hdfs(meta_file)
    itmp_process_meta = ITMPProcessMeta(wfId, tableName, sTime, eTime, status, error.upper(), appId)
    itmp_write(meta_wb, itmp_process_meta)
    log_info(f"itmp_meta1.job_status  : {itmp_process_meta.process_status}")
    meta_wb.stdin.close()
    meta_wb.wait()


def main() -> None:
    args = argument_parser()
    print(sys.argv)
    spark = SparkSession.builder.master("yarn").appName("batch-table").enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel("INFO")

    with open(args.storage_conf, 'r') as con:
        try:
            storage_env_prop = yaml.safe_load(con)
        except yaml.YAMLError as exc:
            sys.exit(f"Error: loading YAML failed {args.storage_conf}")

    cloud_storage = next(iter(storage_env_prop))
    storage_prop = storage_env_prop.get(cloud_storage)
    env_prop = storage_env_prop.get(cloud_storage).get(args.env)

    if storage_prop and env_prop:
        storage_prop.update(env_prop)
    else:
        sys.exit("Error: storage properties configuration is missing required keys")

    storage_prop.update({"sc": spark.sparkContext, "hc": spark})

    # Directly instantiate the storage class instead of using dynamic function calls
    if cloud_storage.lower() == 'azure':
        storage = AzureStorage(cloud_storage, storage_prop)
    else:
        sys.exit(f"Error: Unsupported storage type {cloud_storage}")

    with open(args.conf_file, 'r') as con:
        try:
            properties = yaml.safe_load(con)
            log_info("Read wc_connections file!")
        except yaml.YAMLError as exc:
            log_error(exc)
            sys.exit(1)

    if storage.storage_name:
        print("Storage name:", storage.storage_name)
        print("Datahub url:", storage.driver_url_datahub)
        properties = storage.append_storage_driver(properties,
                                                   find=storage_env_prop.get(cloud_storage).get("path_pattern"),
                                                   file_type="yaml", url_type=storage.driver_url_datahub)

    os.environ["HADOOP_CONF_DIR"] = '/etc/hadoop/conf/'
    os.environ["HADOOP_ROOT_LOGGER"] = 'ERROR'

    if args.batch:
        save_batch_table(spark, properties, args.wfId, args.env, args.bundle, args.domain, args.appId, args.status,
                         args.source, args.start)

    if args.process:
        save_process_table(spark, properties, args.wfId, args.env, args.table, args.appId, args.status, args.error,
                           args.start)

    spark.stop()


if __name__ == "__main__":
    main()