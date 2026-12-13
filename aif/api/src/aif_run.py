# !/bin/python
#####################################################
# File Name: aif_run.py
# Type: Pyspark
# Purpose: To ingest data from API source to Hadoop - Allianz Ingestion Framework - (AIF)
# Created: 20/07/2021
# Last Updated: NA
# Author: IDP
#####################################################

import argparse
import csv
import datetime as F
import getpass
import json
import os
import string
import sys
from collections import OrderedDict
from datetime import *
import yaml
import requests

sys.path.append("src.zip")
from src.utils.Storage import *
from src.aif.aif_meta import AIFMeta
from src.aif.aif_src_stage import stg_load
from src.aif.aif_stg_lake import stg_to_lake
from src.run.create_spark_session import create_spark_session
from src.utils.df_utils import (log_info, log_error, time_stamped, write_to_hdfs,
                                stdin_write_utf8, dict_file_read, aif_meta_write, delete_hdfs_file)
from src.utils.IngestionHandler import get_ingestion_handler


if __name__ == "__main__":
    """
        Method: Main
        Arguments: Command line arguments 
                :param env : "dev" "QA" "uat" "prod"
                :param input feed: csv file that contains table of files to be loaded to hadoop - conf/<input_feed.csv>
                :param conf_file: project specific configuration files - conf/wc_connection.yaml
                :param columns: used for file ingestion - header  and data type details are added to dictionary
                :param mode: "yarn", "client"  
    """
    parser = argparse.ArgumentParser()
    requiredNamed = parser.add_argument_group('required named arguments')
    requiredNamed.add_argument('--env', help='Provide environment [DEV, QA, PRD, UAT]', required=True)
    requiredNamed.add_argument('--input_feed', help='Please provide input feed csv file [/user/xyz/abc.csv]',
                               required=True)
    requiredNamed.add_argument('--conf_file',
                               help='Please provide connection configuration yaml file [/user/xyz/abc.yml]',
                               required=True)
    requiredNamed.add_argument('--active_dt', help='Calendar date n YYYY-MM-DD format', required=True)
    requiredNamed.add_argument('--storage_conf',
                               help='Please provide storage configuration yaml file [/user/xyz/abc.yml]',
                               required=True)
    requiredNamed.add_argument('--options',
                               help='Please provide any additional properties to be read')
    requiredNamed.add_argument('--dict_file',
                               help='Please provide the dictionary schema file ',
                               )

    parser.add_argument("--mode")
    args = parser.parse_args()
    env = args.env.upper()

    try:
        s = create_spark_session("AIF", "local[4]" if args.mode is None else args.mode)
    except Exception as e:
        log_info(e)
        log_error(e)
        sys.exit(1)
    (sc, hc) = s.get_sc_hc()

    cloud_storage = None
    storage = None
    # Added storage configuration for IDP2Cloud
    if args.storage_conf:
        storage_env_prop = {}
        with open(args.storage_conf, 'r') as con:
            try:
                storage_env_prop = yaml.safe_load(con)
            except yaml.YAMLError as exc:
                sys.exit("Error: loading YAML failed" + args.storage_conf)

        cloud_storage = next(iter(storage_env_prop))
        storage_prop = storage_env_prop.get(cloud_storage)

        if storage_prop and storage_env_prop.get(cloud_storage).get(env):
            storage_prop.update(storage_env_prop.get(cloud_storage).get(env))
        else:
            sys.exit("Error: storage properties configuration is missing required keys")
        storage_prop.update({"sc": sc, "hc": hc})
        storage_function = cloud_storage.capitalize() + "Storage"

        try:
            storage = locals().get(storage_function)(cloud_storage, storage_prop)
        except TypeError as e:
            sys.exit("Error: Root key of storage property is incorrect: "+str(e))

    properties = {}
    # Read project specific connection.yaml file - eg: wc_connection.yaml
    with open(args.conf_file, 'r') as con:
        try:
            properties = yaml.safe_load(con)
            log_info("Read wc_connections file !")
        except yaml.YAMLError as exc:
            log_error(exc)
            sys.exit(1)

    if storage.storage_name:
        log_info(f"Storage name: {storage.storage_name}")
        log_info(f"Datahub url: {storage.driver_url_datahub}")
        properties = storage.append_storage_driver(properties,
                                                   find=storage_env_prop.get(cloud_storage).get("path_pattern"),
                                                   file_type="yaml", url_type=storage.driver_url_datahub)

    APP_ID = sc.applicationId

    os.environ["HADOOP_CONF_DIR"] = '/etc/hadoop/conf/'
    os.environ["HADOOP_ROOT_LOGGER"] = 'ERROR'
    # Read the input_feed (csv) to ingest the data from RDBMS to Hadoop platform
    input_feed_list = []
    with open(args.input_feed, 'r') as f:
        records = csv.reader(f)
        headers = next(records)  
        for row in records:
            if len(row) > 0 and isinstance(row, list):
                row = storage.append_storage_driver(row, find=storage_env_prop.get(cloud_storage).get("path_pattern"),
                                                    file_type="csv", url_type=storage.driver_url_datahub)
                input_feed_list.append(OrderedDict(zip(headers, row)))
    # path for audit file creation
    meta_file = properties[env]["meta_path"] + "/" + time_stamped(properties[env][
                                                                      'lob'] + '_ingestion_metadata_') + '.csv'
    meta_wb = write_to_hdfs(meta_file)

    not_loaded_file_path = properties[env][
                               'not_loaded_path'] + "/" + APP_ID + time_stamped('notloaded_tables_feed_') + '.csv'
    not_loaded_wb = write_to_hdfs(not_loaded_file_path)
    stdin_write_utf8(not_loaded_wb, ",".join(input_feed_list[0].keys()) + '\n')
    if len(input_feed_list) == 0:
        log_error("Input feed does not has value")
        sys.exit(1)

    '''
    Read from options. The dictionary is then merged to the properties dictionary.
    '''

    try:
        if args.options:
            for i in args.options.split(','):
                key_value_pair = i.split(':', 1)
                if len(key_value_pair) != 2:
                    raise ValueError(f"Invalid key-value pair: {i}")
                key = key_value_pair[0].strip()
                value = key_value_pair[1].strip()
                properties[env][key] = value
    except ValueError as e:
        log_error(f"Error processing options: {e}")
    except Exception as e:
        log_error(f"An unexpected error occurred: {e}")

    hadoop_conf = storage.hadoop_conf

    process_tables = properties[env].get("process_tables", None)
    if process_tables:
        process_tables_list = [table.strip() for table in process_tables.split('|')] if process_tables else []
        log_info(f"List of tables to be processed: {process_tables}")
    else:
        log_info("No specific tables mentioned in options for processing. All tables in the input feed will be processed.")

    for input_feed in input_feed_list:
        aif_meta = AIFMeta(input_feed['flow_type'], input_feed['lob'], env, input_feed['load_type'],
                           getpass.getuser(),
                           input_feed['source_table'],
                           input_feed['lake_db'] + '.' + input_feed['target_table'], input_feed['storage_type'],
                            input_feed['lake_partitions'],
                                str.replace(input_feed['bucket_columns'], ",", "|"),
                            APP_ID)
        
        if process_tables:
            if input_feed['lake_table'] in process_tables_list:
                tbl_exist_ind = input_feed['lake_table'] in [table.name for table in hc.catalog.listTables(
                    input_feed['lake_db'])]
                '''Ingestion handler to handle ingestion of data from source to staging and then to lake.
                An alternative taken to handle direct changes to the driver python file
                '''
                ret_stg_load, ret_lake_load = get_ingestion_handler(sc, hc, aif_meta, properties, input_feed, args,
                                                                    tbl_exist_ind, hadoop_conf)

                if ret_stg_load == 1:
                    stdin_write_utf8(not_loaded_wb, ",".join(input_feed.values()) + '\n')

                if ret_lake_load == 1:
                    stdin_write_utf8(not_loaded_wb, ",".join(input_feed.values()) + '\n')

            else:
                log_info(f"Skipping table {input_feed['lake_table']} as it is not in the list of tables to be processed.")
        else:
            tbl_exist_ind = input_feed['lake_table'] in [table.name for table in hc.catalog.listTables(
                input_feed['lake_db'])]
            '''Ingestion handler to handle ingestion of data from source to staging and then to lake.
            An alternative taken to handle direct changes to the driver python file
            '''
            ret_stg_load, ret_lake_load = get_ingestion_handler(sc, hc, aif_meta, properties, input_feed, args,
                                                                tbl_exist_ind, hadoop_conf)

            if ret_stg_load == 1:
                stdin_write_utf8(not_loaded_wb, ",".join(input_feed.values()) + '\n')

            if ret_lake_load == 1:
                stdin_write_utf8(not_loaded_wb, ",".join(input_feed.values()) + '\n')

        aif_meta_write(meta_wb, aif_meta, aif_meta.status)

    not_loaded_wb.stdin.close()
    not_loaded_wb.wait()
    rdd = sc.textFile(not_loaded_file_path)
    if rdd.count() > 1:
        log_error("Few or All tables not loaded: Please check %s for more information " % not_loaded_file_path)
        sys.exit(1)
    else:
        delete_hdfs_file(not_loaded_file_path)
    meta_wb.stdin.close()
    meta_wb.wait()
    sc.stop()
