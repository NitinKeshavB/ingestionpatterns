import sys

sys.path.append("src.zip")
from src.run.create_spark_session import *
from src.utils.df_utils import *
from src.aif.aif_db_stage import *
from src.aif.aif_stage_lake import *
#from src.aif.aif_lake_work import *
#from src.aif.aif_hive_csv import *
from src.aif.aif_meta import *
from datetime import datetime, date
import getpass
import argparse, yaml, csv, string, json
from src.utils.Storage import *
#!/bin/python
#####################################################
#File Name: aif_run.py
#Type: Pyspark
#Purpose: To ingest data from source to Hadoop - Allianz Ingestion Framework - (AIF)
#Created: 06/07/2018
#Last Updated: 25/10/2019
#Author: Infosys
#####################################################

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
    requiredNamed.add_argument('--storage_conf',
                               help='Please provide storage configuration yaml file [/user/xyz/abc.yml]',
                               required=True)
    requiredNamed.add_argument('--input_feed', help='Please provide input feed csv file [/user/xyz/abc.csv]',
                               required=True)
    requiredNamed.add_argument('--conf_file',
                               help='Please provide connection configuration yaml file [/user/xyz/abc.yml]',
                               required=True)
    parser.add_argument('--columns',
                        help='Please table schema if not provided [/user/xyz/abc.csv]')
    parser.add_argument('--active_dt',
                        help='Please provide active date [2020-04-28]')
    parser.add_argument("--mode")
    parser.add_argument("--load_threshold")
    args = parser.parse_args()
    env = args.env.upper()
    active_dt = args.active_dt

    properties = {}
    table_columns = {}
    # Read project specific connection.yaml file - eg: wc_connection.yaml


    try:
        s = create_spark_session("AIF", "local[4]" if args.mode is None else args.mode)
    except Exception as e:
        log_info(e)
        log_error(e)
        sys.exit(1)
    (sc, hc) = s.get_sc_hc()
    ####################################################################################################################
    # import Storage.py
    # add sc and hc instances to the storage_prop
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
    # Add cloud_storge and storage_prop to env_property file so its available across the modules


    APP_ID = sc.applicationId
    glb_etl_job_id,delivery_id,insert_count,update_count = '','','0','0'
    os.environ["HADOOP_CONF_DIR"] = '/etc/hadoop/conf/'
    os.environ["HADOOP_ROOT_LOGGER"] = 'ERROR'
    # Read the input_feed (csv) to ingest the data from RDBMS to Hadoop platform
    ####################################################################################################################

    with open(args.conf_file, 'r') as con:
        try:
            properties = yaml.safe_load(con)
            log_info("Read wc_connections file !")
        except yaml.YAMLError as exc:
            log_error(exc)
            sys.exit(1)

    if storage.storage_name:
        properties = storage.append_storage_driver(properties,
                                                   find=storage_env_prop.get(cloud_storage).get("path_pattern"),
                                                   file_type="yaml", url_type=storage.driver_url_datahub)

    #pattern for csv replace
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
    meta_file = properties[env]["meta_path"] + "/" + APP_ID + "_"  + time_stamped(properties[env][
                                                                      'lob'] + '_ingestion_metadata_') + '.csv'
    meta_wb = write_to_hdfs(meta_file)

    not_loaded_file_path = properties[env]['not_loaded_path'] + "/" + APP_ID + time_stamped('notloaded_tables_feed_') + '.csv'
    not_loaded_wb = write_to_hdfs(not_loaded_file_path)
    not_loaded_wb.stdin.write(','.join(input_feed_list[0].keys()).encode('utf-8') + b'\n')
    if len(input_feed_list) == 0:
        log_error("Input feed does not has value")
        sys.exit(1)

    if properties[env].get('local_control_prefix', '') != '':
        control_dt = active_dt or date.today().strftime('%Y-%m-%d')
        control_dt = datetime.strptime(control_dt, '%Y-%m-%d')\
            .strftime(properties[env].get('control_timestamp', '%Y%m%d'))
        fail_control_file = properties[env]['local_control_path'] + "/" + \
                            properties[env]['local_control_prefix'] + "fail_" + control_dt + ".csv"
        success_control_file = properties[env]['local_control_path'] + "/" + \
                               properties[env]['local_control_prefix'] + "success_" + control_dt + ".csv"
        open(str(fail_control_file), 'a').close()

    # Loop through each entry in input feed to ingest data into hive table
    for input_feed in input_feed_list:
        if input_feed['flow_type'] == "ora_hv":
            if properties[env].get("is_intra","no").lower() == "yes":
                # ITMP Audit data information
                aif_meta = ITMP_AIFMeta(input_feed['flow_type'], input_feed['lob'], env,
                                        input_feed['load_type'],
                                        getpass.getuser(),
                                        input_feed['source_db'] + '.' + input_feed['source_table'],
                                        input_feed['lake_db'] + '.' + input_feed['target_table'],
                                        input_feed['storage_type'],
                                        input_feed['split_column'], input_feed['lake_partitions'],
                                        str.replace(input_feed['bucket_columns'], ",", "|"), APP_ID,
                                        glb_etl_job_id, delivery_id, insert_count, update_count)
                aif_meta.start_time = date_time_now()
                properties['load_threshold'] = args.load_threshold

            else:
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
                log_info(f"DB to Stage is success for table {input_feed['target_db']}."
                         f"{input_feed['target_table']}")
                log_info(f"Stage Audit entry for table {aif_meta.target_name} is : " + aif_meta.__str__())
                if properties[env].get("is_intra","no").lower() == "yes":
                    # Function call - stage to prelake layer
                    ret_stage_prelake = stage_prelake(input_feed, hc, properties, env, aif_meta)
                    if ret_stage_prelake == 0:
                        log_info(f"Stage to PreLake is success for table {input_feed['lake_db']}."
                                 f"{input_feed['prelake_table']}")
                        if aif_meta.status != 'PreLake Success': aif_meta.status = 'Skipped PreLake'
                        log_info(f"PreLake Audit entry for table {aif_meta.target_name} is : "
                                 + aif_meta.__str__())
                        # Function call - Prelake to lake layer
                        ret_prelake_lake = prelake_lake(input_feed, hc, properties, env, aif_meta)
                        if ret_prelake_lake == 0:
                            log_info(f"PreLake to Lake is success for table {input_feed['lake_db']}."
                                     f"{input_feed['target_table']}")
                            if aif_meta.status != 'Lake Success': aif_meta.status = 'Skipped Lake'
                            log_info(f"Lake Audit entry for table {aif_meta.target_name} is : "
                                     + aif_meta.__str__())
                        else:
                            aif_meta.status = 'Lake Fail'
                            log_error(f"PreLake to Lake is Fail for table {input_feed['lake_db']}."
                                      f"{input_feed['target_table']}")
                            #not_loaded_wb.stdin.write(",".join(input_feed.values()) + '\n')
                            not_loaded_wb.stdin.write(','.join(input_feed.values()).encode('utf-8') + b'\n')
                    else:
                        aif_meta.status = 'PreLake Fail'
                        log_error(f"Stage to PreLake is Fail for table {input_feed['lake_db']}."
                                  f"{input_feed['prelake_table']}")
                        #not_loaded_wb.stdin.write(",".join(input_feed.values()) + '\n')
                        not_loaded_wb.stdin.write(','.join(input_feed.values()).encode('utf-8') + b'\n')
                else:
                    # Function call - stage to lake layer
                    ret_stage_lake = stage_lake(input_feed, hc, properties, env, aif_meta)
                    if ret_stage_lake == 0:
                        log_info(f"Stage to Lake is success for table {input_feed['lake_db']}."
                                 f"{input_feed['target_table']}")
                        if aif_meta.status != 'Lake Success': aif_meta.status = 'Skipped lake'
                    else:
                        aif_meta.status = 'Lake Fail'
                        log_error(f"Stage to Lake is Fail for table {input_feed['lake_db']}."
                                  f"{input_feed['target_table']}")
                        not_loaded_wb.stdin.write(','.join(input_feed.values()).encode('utf-8') + b'\n')

            else:
                aif_meta.status = 'Stage Fail'
                log_error(f"DB to Stage is Fail for table {input_feed['target_db']}."
                          f"{input_feed['target_table']}")
                #not_loaded_wb.stdin.write(",".join(input_feed.values()) + '\n')
                #not_loaded_wb.stdin.write((",".join(input_feed.values()) + '\n').encode('utf-8'))
                not_loaded_wb.stdin.write(','.join(input_feed.values()).encode('utf-8') + b'\n')

            log_info(f"Final Audit entry for table {aif_meta.target_name} is : " + aif_meta.__str__())
            aif_meta_write(meta_wb, aif_meta, aif_meta.status)
            log_info(f"aif_meta.status  : {aif_meta.status}")
        else:
            log_info("Input Feed Error: Flow type not correct")
            sys.exit(1)
    '''keeps track of not loaded tables. 
    Pull the csv file if table not loaded and rerun with retrieved csv from not loaded path'''
    try:
        not_loaded_wb.stdin.close()
    except BrokenPipeError:
        print("The subprocess closed the pipe earlier.")
    not_loaded_wb.wait()
    rdd = sc.textFile(not_loaded_file_path)
    if properties[env].get('local_control_prefix', '') != '':
        log_info("Following are the files written for date " + str(control_dt))
        run_cmd("ls " + properties[env]['local_control_path'] + "/*" + control_dt + "*")
        run_cmd("ls " + properties[env]['local_target_path'] + "/*/*" + control_dt + "*")
    if rdd.count() > 1:
        log_error(f"Few or All tables not loaded: Please check {not_loaded_file_path} for more information ")
        sys.exit(1)
    else:
        if properties[env].get('local_control_prefix', '') != '':
            os.system("mv " + fail_control_file + " " + success_control_file)
        delete_hdfs_file(not_loaded_file_path)
    meta_wb.stdin.close()
    meta_wb.wait()
    sc.stop()