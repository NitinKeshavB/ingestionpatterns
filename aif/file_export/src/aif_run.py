import sys

sys.path.append("src.zip")
from src.run.create_spark_session import *
from src.utils.df_utils import *
from src.utils.Storage import *
from src.aif.aif_hive_csv import *
from src.aif.aif_hive_txt import *
from src.aif.aif_meta import *
from datetime import datetime, date
import getpass
import argparse, yaml, csv, string, json

# !/bin/python
#####################################################
# File Name: aif_run.py
# Type: Pyspark
# Purpose: To ingest data from source to Hadoop - Allianz Ingestion Framework - (AIF)
# Created: 06/07/2018
# Last Updated: 25/10/2019
# Author: Infosys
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
    requiredNamed.add_argument('--input_feed', help='Please provide input feed csv file [/user/xyz/abc.csv]',
                               required=True)
    requiredNamed.add_argument('--conf_file',
                               help='Please provide connection configuration yaml file [/user/xyz/abc.yml]',
                               required=True)
    parser.add_argument('--filter_list',
                        help='Please provide the date for filter')
    requiredNamed.add_argument('--storage_conf',
                               help='Please provide connection configuration yaml file [/user/xyz/abc.yml]',
                               required=True)
    parser.add_argument("--mode")
    args = parser.parse_args()
    env = args.env.upper()
    filter_list = args.filter_list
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
            sys.exit("Error: Root key of storage property is incorrect: " + str(e))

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
                input_feed_list.append(OrderedDict(zip(headers, row)))
    # path for audit file creation
    meta_file = properties[env]["meta_path"] + "/" + time_stamped(properties[env][
                                                                      'lob'] + str(
        APP_ID) + '_ingestion_metadata_') + '.csv'
    meta_wb = write_to_hdfs(meta_file)
    not_loaded_file_path = properties[env][
                               'not_loaded_path'] + "/" + time_stamped(properties[env][
                                                                           'lob'] + str(
        APP_ID) + 'notloaded_tables_feed_') + '.csv'
    not_loaded_wb = write_to_hdfs(not_loaded_file_path)
    not_loaded_wb.stdin.write((",".join(list(input_feed_list[0].keys())) + '\n').encode('utf-8'))

    if len(input_feed_list) == 0:
        log_error("Input feed does not has value")
        sys.exit(1)

    # Loop through each entry in input feed to ingest data into hive table
    for input_feed in input_feed_list:
        if input_feed['flow_type'] in ["hv_fs", "hv_txt"]:
            aif_meta = AIFMeta(input_feed['flow_type'], input_feed['lob'], env, input_feed['load_type'],
                               getpass.getuser(),
                               input_feed['source_db'] + '.' + input_feed['source_table'],
                               "", input_feed['storage_type'],
                               "NA", "NA", "NA", APP_ID)
            aif_meta.start_time = date_time_now()
            filter_dict = {}

            if input_feed['is_external_filter'] == 'Y':
                for i in filter_list.split(','):
                    key = i.split(':')[0].strip()
                    value = i.split(':')[1].strip()
                    filter_dict[key] = value
                replace_values = input_feed['filter_list']
                for val in replace_values.split(','):
                    if val.strip() not in filter_dict:
                        log_error("No " + val + " passed or passed value is empty")
                        sys.exit(1)
            filter_dict['active_dt'] = filter_dict.get('active_dt') or date.today().strftime('%Y-%m-%d')

            # Conditional logic based on load_type
            if input_feed['flow_type'] == 'hv_fs':
                ret_export = csv_exporter(input_feed, properties[env], hc, aif_meta, filter_dict)
                export_type = 'CSV'
            elif input_feed['flow_type'] == 'hv_txt':
                ret_export = txt_exporter(input_feed, properties[env], hc, aif_meta, filter_dict)
                export_type = 'TXT'
            else:
                log_error('Unknown load_type: {load_type} for table {db}.{tbl}'.format(
                    load_type=input_feed['load_type'],
                    db=input_feed['source_db'],
                    tbl=input_feed['source_table']))
                not_loaded_wb.stdin.write((",".join(list(input_feed.values())) + '\n').encode('utf-8'))
                aif_meta.status = 'Extraction Fail - Unknown load_type'
                aif_meta_write(meta_wb, aif_meta, aif_meta.status)
                continue

            if ret_export == 0:
                log_info('Hive table to {type} is Success for table {db}.{tbl}'.format(
                    type=export_type,
                    db=input_feed['source_db'],
                    tbl=input_feed['source_table']))
            else:
                not_loaded_wb.stdin.write((",".join(list(input_feed.values())) + '\n').encode('utf-8'))
                log_error('Hive table to {type} is Fail for table {db}.{tbl}'.format(
                    type=export_type,
                    db=input_feed['source_db'],
                    tbl=input_feed['source_table']))
            aif_meta_write(meta_wb, aif_meta, aif_meta.status)
            log_info("aif_meta.status  : %s" % aif_meta.status)
        else:
            log_error(
                "Input Feed Error: Flow type " + str(input_feed['flow_type']) + " is not expected for data export")
            sys.exit(1)
    '''keeps track of not loaded tables.
    Pull the csv file if table not loaded and rerun with retrieved csv from not loaded path'''
    not_loaded_wb.stdin.close()
    not_loaded_wb.wait()
    rdd = sc.textFile(not_loaded_file_path)

    if properties[env].get('local_control_prefix', '') != '':
        control_dt = filter_dict['active_dt']
        control_dt = datetime.strptime(control_dt, '%Y-%m-%d').strftime(
            properties[env].get('control_timestamp', '%Y%m%d'))
        fail_control_file = properties[env]['local_control_path'] + "/" + properties[env][
            'local_control_prefix'] + "fail_" + control_dt + ".csv"
        success_control_file = properties[env]['local_control_path'] + "/" + properties[env][
            'local_control_prefix'] + "success_" + control_dt + ".csv"
    if rdd.count() > 1:
        log_error("Few or All tables not loaded: Please check %s for more information " % not_loaded_file_path)
        if properties[env].get('local_control_prefix', '') != '':
            open(str(fail_control_file), 'a').close()
        sys.exit(1)
    else:
        if properties[env].get('local_control_prefix', '') != '':
            open(str(success_control_file), 'a').close()
        delete_hdfs_file(not_loaded_file_path)
    meta_wb.stdin.close()
    meta_wb.wait()
    sc.stop()