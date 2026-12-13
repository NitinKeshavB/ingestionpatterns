from pyspark.sql.functions import lit
from pyspark.sql.functions import *
from datetime import datetime
from datetime import timedelta
import time
from src.utils.df_utils import run_cmd, log_error, log_info, log_warn, get_table_location, drop_table, delete_hdfs_directory,custom_to_iso8601,convert_columns_to_string
import json
import requests
import datetime as F
from functools import reduce
from pyspark.sql import DataFrame
from src.aif.aif_src_stage_cognigy import *
from src.utils.aif_utils import get_password,trigger_notification, send_missing_columns_notification

#####################################################
#File Name: aif_src_stage_liveagent.py
#Type: Pyspark
#Purpose: To ingest data from rdbMS to stage layer - full/incremental
#        Also, to ingest files from HDFS landing location to stage layer
#Created: 06/07/2018
#Last Updated: 25/05/2025
#Author: IDP

#To handle full or incremental data loads from the LiveAgent API endpoint, 
# the process utilizes a YAML file, a dictionary file, and options including start date, end date, project name, and boundary. 
# The boundary parameter is instrumental in determining the number of days to process for incremental loads.
# For instance, if the active date is May 24, 2025, and the boundary is set to 1, the end date becomes May 25, 2025,
# with a time suffix of +00:00:00.000Z (resulting in 2025-05-25T00:00:00.000Z). 
# Incremental loads are processed up to just before the end time, specifically up to May 24, 2025, 23:59:59.999Z. 
# In the below method we are also calculating maximum and minimum timestamps.
#This uses GET requests
#we are also converting the data type to String format before writing to stage to lake
#We are also masking PII Columns in the below method.
# Endpoint Label,Inbox,User runs on full load on daily basis. 
# all the other endpoints(Conversation,ReportingEvent,Message) are in incremental fashion
#We have skip and Top parameter as a mandatory parameter thats why we have Process load and append data(as it has to append in the already created table)
#####################################################

def stg_load_liveagent(sc,hc,aif_meta,properties,input_feed, args,tbl_exist_ind):
    return_code = 0
    env = args.env.upper()
    column_list, mandatory_column_list, hardcoded_column_list, columns_to_drop = get_table_metadata(properties, input_feed, env)
    props = read_properties(properties, args)
    feed = read_input_feed(input_feed)
    print(props["env_props"])
    db_auth_key_liveagent,db_pwd_liveagent= get_header(props["env_props"],alias='api_key_liveagent')
    start_dt= props["start_dt"]
    end_dt= props["end_dt"]
    boundary = props["boundary"] 
    timestamp_filters  = []
    endpoint_value = feed["endpoint_value"]
    log_info("Endpoint: {0}".format(endpoint_value))
    
    if "header" not in props["env_props"]:
        headers = {
            'Content-Type': 'application/json'
        }
    else:
        headers = db_auth_key_liveagent
    if input_feed['load_type']== 'full':
        
        base_url=properties[env]["base_url"]
        
        
    elif input_feed['load_type']== 'incremental':
        base_url=properties[env]["url_incremental"]

    try:
        src_max_column = feed["src_max_column"]
        base_url_max = props["env_props"]["url_max"].format(
            endpoint_value=endpoint_value,
            src_max_column=src_max_column,
            db_pwd_liveagent=db_pwd_liveagent
        )
        base_url_min = props["env_props"]["url_min"].format(
            endpoint_value=endpoint_value,
            src_max_column=src_max_column,
            db_pwd_liveagent=db_pwd_liveagent
        )
        src_max_ts, src_min_ts, src_min_ts_iso = get_min_max_timestamps(
            base_url_max, base_url_min, src_max_column, headers, properties[env]["ssl_certificate"]
            )
       
        active_dt = args.active_dt
        end_date_time = custom_to_iso8601(active_dt,boundary=boundary, datetime_format="%Y-%m-%d")
        
        final_end_date = datetime.strptime(end_date_time, "%Y-%m-%d")
        final_end_date = final_end_date - timedelta(days=1)
        final_end_date = final_end_date.replace(hour=23, minute=59, second=59, microsecond=999000)
        
        # Format as ISO 8601 with Z
        iso_end_date = final_end_date.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
        
        end_date_time  = iso_end_date
        
        date_time = F.datetime.strptime(args.active_dt, '%Y-%m-%d').isoformat()   
        dt_now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    
        if 'no_of_iterations' in input_feed.keys():
            no_of_iter = int(input_feed['no_of_iterations'])
        else:
            no_of_iter = 1
    
        if tbl_exist_ind is True:
            target_mx_ts = str(hc.sql(
                ("select max(({col})) from {db}.{tbl}").format(col=input_feed['lake_max_column'],
                                                                          db=input_feed['lake_db'],
                                                                          tbl=input_feed[
                                                                              'lake_table'])).collect()[0][0])
        else:
            target_mx_ts = ''
    except Exception as e:
        log_info(f"An unexpected error occurred: {e}")

    
    def fetch_data(skip, top,base_url):
        if input_feed['load_type'] == 'full':
            url = base_url.format(endpoint_value = endpoint_value,src_max_column =src_max_column, skip=skip,top=top,db_pwd_liveagent=db_pwd_liveagent)
            
        elif input_feed['load_type'] == 'incremental':
            
            url = base_url.format(endpoint_value = endpoint_value,src_max_column =src_max_column,skip=skip,target_mx_ts=target_mx_ts,end_date_time=end_date_time,top=top,db_pwd_liveagent=db_pwd_liveagent)
            
        retcd, res = url_req('GET', properties, env, headers=headers, url=url)
        return retcd,res
    # Function to append the data without creating the table in case of top and skip parameters; 
    # for 1st time its creates the table using Process-load funation and from 2nd it just appends to already existing table using append_data function
    

    def process_load(properties, input_feed, src_min_ts, src_max_ts, column_list, no_of_iter,retcd,res,aif_meta, env, mandatory_column_list, hardcoded_column_list,
        columns_to_drop, hc, sc, args, endpoint_value, create_table=True
        ):      
        
        
        src_max_column = (input_feed.get('src_max_column') or '').strip() or None
        
        dt_now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        retcd , records_intitial_df,schema = column_schema_check(
            retcd, res, aif_meta, input_feed, properties, env,
            column_list, mandatory_column_list, hardcoded_column_list, columns_to_drop,
            hc, sc, args, endpoint_value, dt_now, src_max_ts,src_max_column
        )
        if retcd == 2:
            return retcd
        
        if retcd == 0 and records_intitial_df and schema is not None:
            if create_table:
                drop_table(input_feed['target_db'], input_feed['target_table'], hc, properties[env], True)
                stg_tbl_loc = get_table_location(input_feed['target_db'], input_feed['target_table'], properties[env])
                # converting all the columns to String data type before creating the Target table
        
        
                hc.sql('''create table {db}.{tbl}({schema}) stored as parquet location '{loc}' '''.format(
                    db=input_feed['target_db'], tbl=input_feed['target_table'], schema=schema,
                    loc=stg_tbl_loc))
                
            write_to_hdfs(column_list,input_feed, records_intitial_df)
        
        return retcd
    
    
    #Function to run in a loop when top and skip parameters are mandatory in API link.
    def api_top_skip_condition_check(base_url,top,target_mx_ts=None):
        skip = 0
        table_created = False
        while True:
            retcd,res = fetch_data(skip, top,base_url)
            last_retcd = retcd
            if res:
                result_length = len(res['value'])
                
                retcd = process_load(
                    properties, input_feed, src_min_ts, src_max_ts, column_list, no_of_iter,
                    retcd, res, aif_meta, env, mandatory_column_list, hardcoded_column_list,
                    columns_to_drop, hc, sc, args, endpoint_value, create_table=not table_created
                )  
                last_retcd= retcd
                table_created = True
                if result_length < top:
                    break
                else:
                    skip += top 
            else:
                if retcd == 1:
                    return_code = 1
                    aif_meta.status = 'Stage Fail'
                    log_error('DB to Stage is Fail for table {db}.{tbl} beccause of bad json response'.format(
                        db=input_feed['target_db'],
                        tbl=input_feed['target_table']))
                break
        return last_retcd
    try:
        if input_feed['load_type'] == 'incremental' and target_mx_ts is not None and endpoint_value not in [ 'User','Label','Inbox']:
            top = 5000
            retcd = api_top_skip_condition_check(base_url,top,target_mx_ts)
            

        elif input_feed['load_type'] == 'full' or target_mx_ts is None:
            #skip = 0
            top = 5000

            retcd = api_top_skip_condition_check(base_url,top,target_mx_ts=None)
        
        return_code = finalize_stage_load(hc, run_cmd, aif_meta, input_feed, properties, env, retcd)
    except Exception as e:
        # Handle/log the exception here
        log_error(e)
        return_code = 1
    return return_code
