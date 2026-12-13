#!/bin/python
#####################################################
#File Name: aif_run.py
#Type: Pyspark
#Purpose: To ingest data from source to Hadoop - Allianz Ingestion Framework - (AIF)
#Created: 06/07/2018
#Last Updated: 25/10/2019
#Author: Infosys
#####################################################
import sys
sys.path.append("src.zip")
import os
import getpass
import argparse
import yaml
import csv

from src.run.create_spark_session import create_spark_session
from src.utils.df_utils import log_info, log_error, log_warn, write_to_hdfs, time_stamped, date_time_now, delete_hdfs_file, aif_meta_write
from src.aif.aif_db_stage import db_stage
from src.aif.aif_stage_lake import stage_lake
from src.aif.aif_lake_work import lake_work
from src.aif.aif_meta import AIFMeta
from collections import OrderedDict

from src.utils import Storage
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
                               help='Please provide connection configuration yaml file [/user/xyz/abc.yml]',
                               required=True)
    parser.add_argument('--columns',
                        help='Please table schema if not provided [/user/xyz/abc.csv]')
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
    table_columns = {}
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
                input_feed_list.append(OrderedDict(zip(headers, row)))
    # path for audit file creation
    meta_file = properties[env]["meta_path"] + "/" + APP_ID + "_"  + time_stamped(properties[env][
                                                                      'lob'] + '_ingestion_metadata_') + '.csv'
    meta_wb = write_to_hdfs(meta_file)
    '''THis csv file will have input feed copied for the tables that were not loaded (failed to load) which can be 
    used to ingest again through AIF'''
    not_loaded_file_path = properties[env]['not_loaded_path'] + "/" + APP_ID + time_stamped('_notloaded_') + '.csv'
    not_loaded_wb = write_to_hdfs(not_loaded_file_path)
    not_loaded_wb.stdin.write((",".join(input_feed_list[0].keys()) + '\n').encode())
    if len(input_feed_list) == 0:
        log_error("Input feed does not has value")
        sys.exit(1)

    # Loop through each entry in input feed to ingest data into hive table
    for input_feed in input_feed_list:
        if input_feed['flow_type'] in ("ss_hv", "ssaz_hv"):
            log_info("-------------------- START INGESTION: {src_db}.{src_tbl} to {tgt_tbl}".format(
                src_db=input_feed['source_db'], src_tbl=input_feed['source_table'], tgt_tbl=input_feed['target_table']))

            # Audit data information
            aif_meta = AIFMeta(input_feed['flow_type'], input_feed['lob'], env, input_feed['load_type'],
                               getpass.getuser(),
                               input_feed['source_db'] + '.' + input_feed['source_table'],
                               input_feed['lake_db'] + '.' + input_feed['target_table'], input_feed['storage_type'],
                               input_feed['split_column'], input_feed['lake_partitions'],
                               str.replace(input_feed['bucket_columns'], ",", "|"), APP_ID)
            aif_meta.start_time = date_time_now()
            # Function call - db to stage
            ret_db_stage = db_stage(input_feed, hc, sc, properties, env, aif_meta)
            if ret_db_stage == 0:
                log_info('DB to Stage is success for table {db}.{tbl}'.format(db=input_feed['target_db'],
                                                                              tbl=input_feed['target_table']))
                if aif_meta.status != 'Stage Success': aif_meta.status = 'Skipped Stage'
            else:
                aif_meta.status = 'Stage Fail'
                not_loaded_wb.stdin.write((",".join(input_feed.values()) + '\n').encode('utf-8'))
                log_error('DB to Stage is Fail for table {db}.{tbl}'.format(db=input_feed['target_db'],
                                                                            tbl=input_feed['target_table']))
            # Each layer runs only if the previous one succeeded; the first failure is the status reported and the notloaded row is written once, at that layer.
            if ret_db_stage != 0:
                log_warn('Skipped stage to lake: db to stage failed for table {db}.{tbl}'.format(
                    db=input_feed['target_db'], tbl=input_feed['target_table']))
                log_warn('Skipped lake to work: db to stage failed for table {db}.{tbl}'.format(
                    db=input_feed['target_db'], tbl=input_feed['target_table']))
            else:
                # Function call - stage to lake layer
                ret_stage_lake = stage_lake(input_feed, hc, properties, env, aif_meta)
                if ret_stage_lake == 0:
                    log_info('Stage to Lake is success for table {db}.{tbl}'.format(db=input_feed['lake_db'],
                                                                                   tbl=input_feed['target_table']))
                    if aif_meta.status != 'Lake Success': aif_meta.status = 'Skipped Lake'
                else:
                    aif_meta.status = 'Lake Fail'
                    not_loaded_wb.stdin.write((",".join(input_feed.values()) + '\n').encode('utf-8'))
                    log_error('Stage to Lake is Fail for table {db}.{tbl}'.format(db=input_feed['lake_db'],
                                                                              tbl=input_feed['target_table']))

                if ret_stage_lake != 0:
                    log_warn('Skipped lake to work: stage to lake failed for table {db}.{tbl}'.format(
                        db=input_feed['lake_db'], tbl=input_feed['target_table']))
                else:
                    # Function call - lake to work layer
                    ret_lake_work = lake_work(input_feed, hc, properties, env, aif_meta)
                    if ret_lake_work == 0:
                        # work_db is empty for feeds with no work layer, so name the table instead of printing a bare leading dot.
                        log_info('Lake to Work is success for table {db}.{tbl}'.format(
                            db=input_feed['work_db'] or '<no work layer>', tbl=input_feed['target_table']))
                    else:
                        not_loaded_wb.stdin.write((",".join(input_feed.values()) + '\n').encode('utf-8'))
                        log_error('Lake to Work is Fail for table {db}.{tbl}'.format(db=input_feed['work_db'],
                                                                                 tbl=input_feed['target_table']))

            log_info(f"aif_meta.status  : {aif_meta.status}")
            aif_meta_write(meta_wb, aif_meta, aif_meta.status)
        else:
            log_info("Input Feed Error: Flow type not correct")
            sys.exit(1)
    '''keeps track of not loaded tables. 
    Pull the csv file if table not loaded and rerun with retrieved csv from not loaded path'''
    not_loaded_wb.stdin.close()
    not_loaded_wb.wait()
    rdd = sc.textFile(not_loaded_file_path)
    if rdd.count() > 1:
        log_error(f"Few or All tables not loaded: Please check {not_loaded_file_path} for more information ")
        sys.exit(1)
    else:
        delete_hdfs_file(not_loaded_file_path)
    meta_wb.stdin.close()
    meta_wb.wait()

    sc.stop()