from pyspark.sql.functions import lit
from pyspark.sql.functions import *
from datetime import datetime
from datetime import timedelta
from pyspark.sql.functions import explode, col, struct, collect_list,expr
from pyspark.sql.types import StructType, StructField, StringType
import time
from src.utils.df_utils import run_cmd, log_error, log_info, log_warn, get_table_location, drop_table, delete_hdfs_directory,custom_to_iso8601,convert_columns_to_string
import json
import requests
import datetime as F
from functools import reduce
from pyspark.sql import DataFrame
from src.utils.aif_utils import get_password, trigger_notification, send_missing_columns_notification
#####################################################
#File Name: aif_src_stage_cognigy.py
#Type: Pyspark
#Purpose: To ingest data from rdbMS to stage layer - full/incremental
#        Also, to ingest files from HDFS landing location to stage layer
#Created: 06/07/2018
#Last Updated: 27/05/2025
#Author: IDP

#To handle full or incremental data loads from the Cognigy API endpoint, 
# the process utilizes a YAML file, a dictionary file, and options including start date, end date, project name, and boundary. 
# The boundary parameter is instrumental in determining the number of days to process for incremental loads.
# For instance, if the active date is May 24, 2025, and the boundary is set to 1, the end date becomes May 25, 2025,
# with a time suffix of +00:00:00.000Z (resulting in 2025-05-25T00:00:00.000Z). 
# Incremental loads are processed up to just before the end time, specifically up to May 24, 2025, 23:59:59.999Z. 
# In the below method we are also calculating maximum and minimum timestamps.
#This uses GET requests
#we are also converting the data type to String format before writing to stage to lake
#We are also masking PII Columns in the below method.
# Endpoint Steps runs on full load on every day basis. 
# all the other endpoints(Analytics,Conversations,LiveagentEscalations,Sessions,Executedsteps) are in incremental fashion
#####################################################

def get_table_metadata(properties, input_feed, env):
    try:
        dic_file = properties[env]["CONFIG_DIC_FILE_NAME"]
        with open(dic_file.strip(), 'r') as f:
            table_columns = json.load(f)
        table_info = table_columns['tables'].get(input_feed['target_table'], {})
        column_list = [col.strip() for col in table_info.get('sel_fields', '').split(",") if col.strip()]
        mandatory_column_list = [col.strip() for col in table_info.get('mandatory_fields', '').split(",") if col.strip()]
        hardcoded_column_list = [col.strip() for col in table_info.get('hardcoded_columns', '').split(",") if col.strip()]
        columns_to_drop = [col.strip() for col in table_info.get('columns_to_drop', '').split(",") if col.strip()]
        return column_list, mandatory_column_list, hardcoded_column_list, columns_to_drop
    except Exception as e:
        log_error(f"Error in get_table_metadata: {e}")
        return [], [], [], []
def read_properties(properties, args):
    """
    Returns environment-specific properties.
    """
    env = args.env.upper()
    env_props = properties.get(env, {})
    start_dt = env_props.get('start_date', None)
    end_dt = env_props.get('end_date', None)
    boundary = env_props.get('boundary', None)
    dic_file = env_props.get("CONFIG_DIC_FILE_NAME", None)
    credential_file = env_props.get("credential_file", None)
    base_url = env_props.get("base_url", None)
    base_url_steps_reference = env_props.get("base_url_steps_reference", None)
    url_max = env_props.get("url_max", None)
    url_min = env_props.get("url_min", None)
    url_incremental = env_props.get("url_incremental", None)
    ssl_certificate = env_props.get("ssl_certificate", None)
    mail_list = env_props.get("mail_list", None)
    return {
        "env": env,
        "env_props": env_props,
        "start_dt": start_dt,
        "end_dt": end_dt,
        "boundary": boundary,
        "dic_file": dic_file,
        "credential_file": credential_file,
        "base_url": base_url,
        "base_url_steps_reference": base_url_steps_reference,
        "url_max": url_max,
        "url_min": url_min,
        "url_incremental": url_incremental,
        "ssl_certificate": ssl_certificate,
        "mail_list": mail_list
    }

def read_input_feed(input_feed):
    """
    Returns input feed parameters.
    """
    target_table = input_feed.get('target_table', None)
    src_max_column = input_feed.get('src_max_column', '').strip() or None
    lake_max_column = input_feed.get('lake_max_column', '').strip() or None
    lake_db = input_feed.get('lake_db', None)
    lake_table = input_feed.get('lake_table', None)
    endpoint = input_feed.get('endpoint', None)
    load_type = input_feed.get('load_type', None)
    no_of_iterations = int(input_feed.get('no_of_iterations', 1))
    target_db = input_feed.get('target_db', None)
    return {
        "target_table": target_table,
        "src_max_column": src_max_column,
        "lake_max_column": lake_max_column,
        "lake_db": lake_db,
        "lake_table": lake_table,
        "endpoint_value": endpoint,
        "load_type": load_type,
        "no_of_iterations": no_of_iterations,
        "target_db": target_db
    }
def get_min_max_timestamps(base_url_max, base_url_min, src_max_column, headers, ssl_certificate):

    # Get max timestamp
    response_max = requests.get(base_url_max, headers=headers, verify=ssl_certificate).json()
    src_max_ts = response_max['value'][0][src_max_column][0:19]

    # Get min timestamp
    response_min = requests.get(base_url_min, headers=headers, verify=ssl_certificate).json()
    src_min_ts = str(response_min['value'][0][src_max_column])[0:19]

    # Calculate src_min_ts_temp and isoformat
    initial_ts = datetime.strptime(src_min_ts, '%Y-%m-%dT%H:%M:%S')
    src_min_ts_temp = initial_ts - timedelta(days=1)
    src_min_ts_iso = F.datetime.strptime(src_min_ts_temp.strftime('%Y-%m-%dT%H:%M:%S'), '%Y-%m-%dT%H:%M:%S').isoformat()

    return src_max_ts, src_min_ts, src_min_ts_iso
def url_req(type, properties, env, headers=None, payload=None, url=None):
    max_retries = 3
    for i in range(max_retries):
        try:
            if type == 'POST':
                req = requests.post(url, headers=headers, data=payload, verify=properties[env]["ssl_certificate"])
            elif type == 'GET':
                req = requests.get(url, headers=headers, verify=properties[env]["ssl_certificate"])
            else:
                log_error(f"Unsupported request type: {type}")
                return (1, None)
            res = req.json()
            return (0, res)
        except requests.exceptions.RequestException as err:
            log_error(f"Request error: {err}")
            time.sleep(10)
        except Exception as err:
            log_error(f"General error: {err}")
            time.sleep(10)
    log_error(url)
    log_error("Not a valid json response after retries")
    return (1, None)

def write_to_hdfs(column_list,input_feed, df):
            df = df.select(*column_list)
            df.write.format("hive").mode("append").saveAsTable(
                input_feed['target_db'] + "." + input_feed['target_table'])

def column_schema_check(
    retcd,
    res,
    aif_meta,
    input_feed,
    properties,
    env,
    column_list,
    mandatory_column_list,
    hardcoded_column_list,
    columns_to_drop,
    hc,
    sc,
    args,
    endpoint_value,
    dt_now,
    src_max_ts=None,src_max_column = None
):
    """
    Processes API response, checks schema, creates/appends to table, and writes data.

    Args:
        retcd: Return code from API call (0=success, 1=fail)
        res: API response (dict)
        aif_meta: Metadata object for status
        input_feed: Table info dict
        properties: Main config dict
        env: Environment string
        column_list: List of columns to select
        mandatory_column_list: List of mandatory columns
        hardcoded_column_list: List of hardcoded columns
        columns_to_drop: Columns to drop from DataFrame
        hc: Spark SQL context/session
        sc: Spark context
        args: Arguments object (for active_dt)
        endpoint_value: Endpoint/table name
        dt_now: Current timestamp string
        src_max_ts: Max timestamp value for max_src_dt column (optional)
        create_table: If True, drop/create table; else, append only
    Returns:
        retcd (int): 0=success, 1=fail, 2=skipped
    """
    if retcd == 1:
        aif_meta.status = 'Stage Fail'
        log_error('DB to Stage is Fail for table {db}.{tbl} because of bad json response'.format(
            db=input_feed['target_db'],
            tbl=input_feed['target_table']))
        return retcd,None,None
    
    if not res.get('value') or len(res['value']) == 0:
        stg_tbl_loc = get_table_location(input_feed['target_db'], input_feed['target_table'], properties[env])
        stg_tbl_loc = stg_tbl_loc + "/*"
        
        delete_hdfs_directory(stg_tbl_loc, True)
        
        aif_meta.status = 'Skipped Stage'
        return 2,None,None
    
    json_dump = json.dumps(res['value'])
    initial_df = hc.read.option('multiline', "true").json(sc.parallelize([json_dump]))
    existing_columns = initial_df.columns
    columns_to_drop_actual = [col for col in columns_to_drop if col in existing_columns]
    if columns_to_drop_actual:
        initial_df = initial_df.drop(*columns_to_drop_actual)
    
    # Log extra columns
    extra_columns_in_source = [col for col in initial_df.columns if col not in column_list]
    if extra_columns_in_source:
        log_info(f"Extra new columns in source (not used in staging table): {extra_columns_in_source}")

    # Check for missing columns
    missing_columns = [col for col in column_list if col not in initial_df.columns]
    missing_mandatory = [col for col in missing_columns if col in mandatory_column_list]
    missing_non_mandatory = [col for col in missing_columns if col not in mandatory_column_list and col not in ("max_src_dt")]
    log_error("missing_non_mandatory: {0}".format(missing_non_mandatory))

    # Add hardcoded columns as None if missing
    for col_name in hardcoded_column_list:
        if col_name not in missing_columns:
            initial_df = initial_df.withColumn(col_name, lit(None).cast(StringType()))
    #testing purpose
        
    #missing_mandatory = [col for col in mandatory_column_list if col not in initial_df.columns]
    # If missing mandatory columns, log and notify
    if missing_mandatory:
        log_error(f"Alert: Missing mandatory fields in the item {endpoint_value}: {missing_mandatory}")
        temp_properties = dict(properties)
        temp_properties['missing_mandatory_columns_list'] = {endpoint_value: missing_mandatory}
        try:
            log_info("Triggering send_missing_columns_notification...")
            send_missing_columns_notification(temp_properties, env, args.active_dt)
            log_info("send_missing_columns_notification triggered successfully.")
        except Exception as notify_ex:
            log_error(f"Failed to send missing columns notification: {notify_ex}")
        raise ValueError(f"Missing mandatory columns for {endpoint_value}: {missing_mandatory}")

    # Add non-mandatory missing columns as None
    for col_name in missing_columns:
        if col_name not in mandatory_column_list:
            initial_df = initial_df.withColumn(col_name, lit(None).cast(StringType()))

    
    initial_df = initial_df.select(*column_list)
    string_df = convert_columns_to_string(initial_df)
    ddl_schema = string_df.schema.json()
    schema = sc._jvm.org.apache.spark.sql.types.DataType.fromJson(ddl_schema).toDDL()
    records_intitial_df=string_df
    if src_max_column is not None and src_max_column.strip() != "":
        records_intitial_df = records_intitial_df.withColumn("max_src_dt", lit(src_max_ts))

    return 0,records_intitial_df,schema


def process_load(sc,hc,aif_meta, properties,env, headers, input_feed, column_list,mandatory_column_list, hardcoded_column_list,columns_to_drop, no_of_iter,url,args,src_max_ts=None,target_mx_ts=None):  
    missing_column_list = {}
    
    missing_mandatory_columns = [] 
    src_max_column = (input_feed.get('src_max_column') or '').strip() or None
    endpoint_value = input_feed.get('endpoint_value') 
    
    dt_now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    retcd, res = url_req('GET',properties, env, headers=headers, url=url)
    retcd , records_intitial_df,schema = column_schema_check(
            retcd, res, aif_meta, input_feed, properties, env,
            column_list, mandatory_column_list, hardcoded_column_list, columns_to_drop,
            hc, sc, args, endpoint_value, dt_now, src_max_ts,src_max_column
        )
    if retcd == 2:
        return retcd  # Early return if skipped

    if retcd == 0 and records_intitial_df and schema is not None:
        drop_table(input_feed['target_db'], input_feed['target_table'], hc, properties[env], True)
        stg_tbl_loc = get_table_location(input_feed['target_db'], input_feed['target_table'], properties[env])
        # converting all the columns to String data type before creating the Target table
        
        
        hc.sql('''create table {db}.{tbl}({schema}) stored as parquet location '{loc}' '''.format(
            db=input_feed['target_db'], tbl=input_feed['target_table'], schema=schema,
            loc=stg_tbl_loc))
        
        

    write_to_hdfs(column_list, input_feed,records_intitial_df)
    return retcd
def finalize_stage_load(hc, run_cmd, aif_meta, input_feed, properties, env, retcd, exception=None):
    return_code = 0
    if retcd == 1:
        return_code = 1
        aif_meta.status = 'Stage Fail'
        log_error('DB to Stage is Fail for table {db}.{tbl} because of bad json response'.format(
            db=input_feed['target_db'],
            tbl=input_feed['target_table']))
        return return_code

    try:
        stg_tbl_loc = get_table_location(input_feed['target_db'], input_feed['target_table'], properties[env])
        hc.sql('refresh table {db}.{tbl}'.format(db=input_feed['target_db'], tbl=input_feed['target_table']))
        hive_count = hc.read.table(
            '{db}.{tbl}'.format(db=input_feed['target_db'], tbl=input_feed['target_table'])).count()
        ret_size = run_cmd('hadoop fs -du -h -s {loc}'.format(loc=stg_tbl_loc))
        bytes_written = ret_size.stdout.split("  ")[0]
        aif_meta.target_count = hive_count
        aif_meta.data_size_mb = bytes_written
        aif_meta.status = 'Stage Success'
    except ValueError as ve:
        log_error(f"Handling missing mandatory columns for {input_feed['endpoint']}: {str(ve)}")
        aif_meta.status = 'Stage Fail'
        log_error('DB to Stage is Fail for table because of mandatory columns missing')
        return_code = 1
    except Exception as e:
        log_error(e)
        aif_meta.status = 'Stage Fail'
        log_error('DB to Stage is Fail for table {db}.{tbl}'.format(
            db=input_feed['target_db'],
            tbl=input_feed['target_table']))
        return_code = 1
   
    return return_code

def get_header(properties, alias):
    
    # where alias is to be passed like this
    # db_pwd,db_pwd_cognigy= get_header(properties[env],alias='api_key_cognigy')
    if properties.get('credential_file'):
        dp_key = get_password(properties, 'dp_key')
        properties['header']['Authorization'] = properties['header'].get('Authorization').format(db_pwd=dp_key) 
        # Retrieve using the specified alias
        try:
            db_pwd = get_password(properties, alias)
        except Exception as e:
            log_info(f"Error retrieving credential with alias '{alias}': {e}")
            db_pwd = None
    return properties['header'], db_pwd


def stg_load_cognigy(sc,hc,aif_meta,properties,input_feed, args,tbl_exist_ind):
    return_code = 0
    env = args.env.upper()
    column_list, mandatory_column_list, hardcoded_column_list, columns_to_drop = get_table_metadata(properties, input_feed, env)
    props = read_properties(properties, args)
    feed = read_input_feed(input_feed)
    db_pwd,db_pwd_cognigy= get_header(props["env_props"],alias='api_key_cognigy')
    """
    headers_props = get_header(props["env_props"])
    print(headers_props)
    db_pwd = headers_props.get('Authorization')
    print(db_pwd)
    print('after db pwd')
    db_pwd_cognigy = headers_props.get('api_key')
    print(db_pwd_cognigy)
    """
    start_dt= props["start_dt"]
    end_dt= props["end_dt"]
    boundary = props["boundary"] 
    timestamp_filters  = []
    endpoint_value = feed["endpoint_value"]
    log_info("Endpoint: {0}".format(endpoint_value))
    is_steps = endpoint_value == 'Steps'
    if "header" not in props["env_props"]:
        headers = {
            'Content-Type': 'application/json'
        }
    else:
        headers = db_pwd
    """The functionality dynamically processes a URL link using start_date and end_date parameters when provided, primarily facilitating full load batch processing, and operates effectively even if these date parameters are absent."""
    if is_steps:
        try:
            # Steps endpoint: no max/min/timestamp logic, use steps URL
            src_max_column = (feed.get("src_max_column") or "").strip() or None
            base_url = props["env_props"]["base_url_steps_reference"]
            final_url_full = base_url.format(db_pwd_cognigy=db_pwd_cognigy)
            # No src_max_column, no base_url_max/min, no timestamp logic
            src_max_ts = None
            src_min_ts = None
        except Exception as e:
            log_info(f"An unexpected error occurred: {e}")
    else:
        try:
            src_max_column = feed["src_max_column"]
            base_url = props["env_props"]["base_url"]
            base_url_max = props["env_props"]["url_max"].format(
                endpoint_value=endpoint_value,
                src_max_column=src_max_column,
                db_pwd_cognigy=db_pwd_cognigy
            )
            base_url_min = props["env_props"]["url_min"].format(
                endpoint_value=endpoint_value,
                src_max_column=src_max_column,
                db_pwd_cognigy=db_pwd_cognigy
            )
            src_max_ts, src_min_ts, src_min_ts_iso = get_min_max_timestamps(
                base_url_max, base_url_min, src_max_column, headers, properties[env]["ssl_certificate"]
                )
            
            
            log_info("Source Max Timestamp: {0}".format(src_max_ts))
            
        
            log_info("Source Min Timestamp: {0}".format(src_min_ts))
            
            """The functionality dynamically processes a URL link using start_date and end_date parameters when provided, primarily facilitating full load batch processing, and operates effectively even if these date parameters are absent."""
            
            if start_dt is not None and start_dt.lower() != 'null':
                timestamp_filters.append(f"{src_max_column} gt {start_dt}")

            if end_dt is not None and end_dt.lower() != 'null':
                timestamp_filters.append(f"{src_max_column} lt {end_dt}")
                
            
            if timestamp_filters:
                timestamp_filters_str = " and " + " and ".join(timestamp_filters)
                
                final_url_full = base_url.format(endpoint_value=endpoint_value,timestamp_filters=timestamp_filters_str,db_pwd_cognigy=db_pwd_cognigy)
                
            else:
                timestamp_filters_str = ""
                final_url_full = base_url.format(endpoint_value=endpoint_value,timestamp_filters=timestamp_filters_str,db_pwd_cognigy=db_pwd_cognigy)
                

            final_url_full = base_url.format(endpoint_value=endpoint_value,timestamp_filters=timestamp_filters_str,db_pwd_cognigy=db_pwd_cognigy)
        except Exception as e:
            log_info(f"An unexpected error occurred: {e}")
        
    active_dt = args.active_dt
    end_date_time = custom_to_iso8601(active_dt,boundary=boundary, datetime_format="%Y-%m-%d")
    
    final_end_date = datetime.strptime(end_date_time, "%Y-%m-%d")
    final_end_date = final_end_date - timedelta(days=1)
    final_end_date = final_end_date.replace(hour=23, minute=59, second=59, microsecond=999000)
    
    # Format as ISO 8601 with Z
    iso_end_date = final_end_date.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    
    end_date_time  = iso_end_date
    
    dt_now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    
    if 'no_of_iterations' in input_feed.keys():
        no_of_iter = int(input_feed['no_of_iterations'])
    else:
        no_of_iter = 1
    
    if not is_steps and tbl_exist_ind is True:
        target_mx_ts = str(hc.sql(
            ("select max({col}) from {db}.{tbl}").format(col=input_feed['lake_max_column'],
                                                                      db=input_feed['lake_db'],
                                                                      tbl=input_feed[
                                                                          'lake_table'])).collect()[0][0])
    else:
        target_mx_ts = ''
    
    try:
        if feed["load_type"] == 'incremental' and target_mx_ts is not None and endpoint_value != 'Steps':
            base_url_incremental=props["env_props"]["url_incremental"]
            url = base_url_incremental.format(endpoint_value=endpoint_value,src_max_column=src_max_column,target_mx_ts=target_mx_ts,end_date_time=end_date_time,db_pwd_cognigy=db_pwd_cognigy)
            
            retcd = process_load(sc,hc,aif_meta,properties, env, headers,feed,column_list,mandatory_column_list, hardcoded_column_list,columns_to_drop, no_of_iter,url,args,src_max_ts,target_mx_ts)


        elif feed["load_type"] == 'full' or target_mx_ts is None:
            base_url=props["env_props"]["base_url"]
            url =final_url_full
            
            retcd = process_load(sc,hc,aif_meta,properties, env, headers, feed,column_list,mandatory_column_list, hardcoded_column_list,columns_to_drop, no_of_iter,url,args,src_max_ts,target_mx_ts=None)

        return_code = finalize_stage_load(hc, run_cmd, aif_meta, input_feed, properties, env, retcd)

    except Exception as e:
        # Handle/log the exception here
        log_error(e)
        return_code = 1
    return return_code
    