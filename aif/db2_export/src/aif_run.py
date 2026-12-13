# !/bin/python
#####################################################
# File Name: aif_run.py
# Type: Pyspark
# Purpose: To ingest data from Hadoop to db2 - Allianz Ingestion Framework - (AIF)
# Created: 2025-04-29
# Last Updated: 2025-05-21
# Author: HCLTech
#####################################################
import sys

sys.path.append("src.zip")
import argparse
import csv
import getpass
import json
import os
from collections import OrderedDict

import yaml

from src.aif.aif_meta import *
from src.aif.aif_stage_db import *
from src.run.create_spark_session import *
from src.utils.df_utils import *
from src.utils.Storage import *

if __name__ == "__main__":
    """
        Method: Main
        Arguments: Command line arguments 
                :param env : "dev" "QA" "uat" "prod"
                :param input feed: csv file that contains table of files to be loaded to hadoop - conf/<input_feed.csv>
                :param conf_file: project specific configuration files - conf/wc_connection.yaml
                :param columns: used for file ingestion - header  and data type details are added to dictionary
                :param mode: "yarn", "client" 
                :param json_file: json file contains db2 table properties. it is mandatory for hive to db2 flow type, Optional for remaining flows. conf/<file_name.json>
    """
    parser = argparse.ArgumentParser()
    requiredNamed = parser.add_argument_group('required named arguments')
    requiredNamed.add_argument('--env', help='Provide environment [DEV, QA, PRD, UAT]', required=True)
    requiredNamed.add_argument('--input_feed', help='Please provide input feed csv file [/user/xyz/abc.csv]',
                               required=True)
    requiredNamed.add_argument('--conf_file',
                               help='Please provide connection configuration yaml file [/user/xyz/abc.yml]',
                               required=True)
    requiredNamed.add_argument('--storage_conf',
                               help='Please provide storage configuration yaml file [/user/xyz/abc.yml]',
                               required=True)
    parser.add_argument("--mode")
    parser.add_argument('--db2_dic', 
                        help='Please provide storage configuration .dic file [/user/xyz/abc.dic]',
                        required=False)
    args = parser.parse_args()
    env = args.env.upper()

    try:
        s = create_spark_session("AIF", "local[4]" if args.mode is None else args.mode)
    except Exception as e:
        log_info(e)
        log_error(e)
        sys.exit(1)
    (sc, hc) = s.get_sc_hc()
    
    ###Added storage configuration for IDP2Cloud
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
        print("Storage name:", storage.storage_name)
        print("Datahub url:", storage.driver_url_datahub)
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


    # Loop through each entry in input feed to ingest data into hive table
    for input_feed in input_feed_list:
        if input_feed['flow_type'] == "hv_db2":

            if not args.db2_dic:
                parser.error("--db2_dic path is required for hv_db2 data ingestion")

            with open(str(args.db2_dic), 'r') as con:
                dic_file = json.load(con)

            json_obj = dic_file[input_feed['target_table'].split(".")[1].lower()]

            # Audit data information
            aif_meta = AIFMeta(input_feed['flow_type'], input_feed['lob'], env, input_feed['load_type'],
                               getpass.getuser(),
                               input_feed['source_db'] + '.' + input_feed['source_table'],
                               input_feed['lake_db'] + '.' + input_feed['target_table'], input_feed['storage_type'],
                               input_feed['split_column'], input_feed['lake_partitions'],
                               str.replace(input_feed['bucket_columns'], ",", "|"), APP_ID)
            aif_meta.start_time = date_time_now()
            
            # Function call - stage to db
            ret_stage_db = stage_db(input_feed, hc, sc, properties, env, aif_meta, json_obj)
            if ret_stage_db == 0:
                log_info('Stage to DB is success for table {db}.{tbl}'.format(db=input_feed['target_db'],
                                                                              tbl=input_feed['target_table']))
            else:
                aif_meta.status = 'db Fail'
                stdin_write_utf8(not_loaded_wb , ",".join(input_feed.values()) + '\n')
                log_error('Stage to DB is Fail for table {db}.{tbl}'.format(db=input_feed['target_db'],
                                                                            tbl=input_feed['target_table']))

            aif_meta_write(meta_wb, aif_meta, aif_meta.status)
            log_info("aif_meta.status  : %s" % aif_meta.status)

        else:
            log_error("Input Feed Error: Flow type " + str(input_feed['flow_type']) + " is not expected for db2 ingestion")
            sys.exit(1)
    '''keeps track of not loaded tables. 
    Pull the csv file if table not loaded and rerun with retrieved csv from not loaded path'''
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
