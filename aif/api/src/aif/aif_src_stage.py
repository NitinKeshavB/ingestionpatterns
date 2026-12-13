from pyspark.sql.functions import lit,explode, col, struct, collect_list,expr
from pyspark.sql.functions import *
from datetime import datetime
from datetime import timedelta
import time
from src.utils.df_utils import run_cmd, log_error, log_info, log_warn, get_table_location, drop_table, delete_hdfs_directory,time_stamped,stdin_write_utf8
import json
import requests
import datetime as F
from functools import reduce
from pyspark.sql import DataFrame
from src.aif.aif_src_stage_cognigy import *
from src.aif.aif_src_stg_liveagent import *

#####################################################
#File Name: aif_src_stage.py
#Type: Pyspark
#Purpose: To ingest data from rdbMS to stage layer - full/incremental
#        Also, to ingest files from HDFS landing location to stage layer for Salesforce,Cognigy and Liveagent Project
#Created: 06/07/2018
#Last Updated: 25/05/2025
#Author: IDP
#####################################################

def stg_load(sc,hc,aif_meta,properties,input_feed, args,tbl_exist_ind,project='salesforce'):
    return_code = 0
    env = args.env.upper()
    if project.lower() == 'salesforce':
        if "header" not in properties[env]:
            headers = {
                'Content-Type': 'application/json'
            }
        else:
            headers = properties[env]["header"]
        date_time = F.datetime.strptime(args.active_dt, '%Y-%m-%d').isoformat()   
        dt_now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        payload = json.dumps({"q": input_feed['max_query'] + ' where '+ input_feed['src_max_column'] + ' < ' + date_time + 'Z'})

        req = requests.request("POST", url=properties[env]["base_url"], headers=headers, data=payload, verify=properties[env]["ssl_certificate"]).json()
        src_max_ts=str(req['records'][0]['expr0'])[0:19]
        log_info("Source Max Timestamp Payload: {0}".format(payload))
        payload_source_min_ts = json.dumps({"q": 'SELECT min('+ input_feed['src_max_column'] +') from ' + input_feed['source_table']})
        source_min_ts_req = requests.request("POST", url=properties[env]["base_url"], headers=headers,
                                            data=payload_source_min_ts, verify=properties[env]["ssl_certificate"]).json()
        src_min_ts = str(source_min_ts_req['records'][0]['expr0'])[0:19]
        column_list = ["records","max_src_dt","load_dt"]
        log_info("Source Min Timestamp Payload: {0}".format(payload_source_min_ts))
        log_info("Source Min Timestamp: {0}".format(src_min_ts))
        log_info("Source Max Timestamp: {0}".format(src_max_ts))
        initial_ts = datetime.strptime(src_min_ts, '%Y-%m-%dT%H:%M:%S')
        src_min_ts_temp = initial_ts - timedelta(days=1)
        src_min_ts = F.datetime.strptime(src_min_ts_temp.strftime('%Y-%m-%dT%H:%M:%S'), '%Y-%m-%dT%H:%M:%S').isoformat()

        if 'no_of_iterations' in input_feed.keys():
            no_of_iter = int(input_feed['no_of_iterations'])
        else:
            no_of_iter = 1


        if tbl_exist_ind is True:
            target_mx_ts = str(hc.sql(
                ("select max(substr({col},1,19)) from {db}.{tbl}").format(col=input_feed['lake_max_column'],
                                                                        db=input_feed['lake_db'],
                                                                        tbl=input_feed[
                                                                            'lake_table'])).collect()[0][0])
        else:
            target_mx_ts = ''



        def url_req(type,headers=None,payload=None,url=None):
            i=0
            while i<=2:
                try:
                    if type == 'POST':
                        req = requests.request("POST", url=url, headers=headers, data=payload, verify=properties[env]["ssl_certificate"])
                    elif type == 'GET':
                        if headers is not None:
                            req = requests.request("GET", url=url, headers=headers, verify=properties[env]["ssl_certificate"])
                        else:
                            req = requests.request("GET", url=url)
                except requests.exceptions.HTTPError as errh:
                    log_error(errh)
                    return (1,None)
                except requests.exceptions.ConnectionError as errc:
                    log_error(errc)
                    return (1, None)
                except requests.exceptions.Timeout as errt:
                    log_error(errt)
                    return (1, None)
                except requests.exceptions.RequestException as err:
                    log_error(err)
                    return (1, None)
                try:
                    res = req.json()
                    return (0,res)
                except:
                    time.sleep(10)
                    i=i+1
                    continue
            else:
                log_error(url)
                log_error("Not a valid json response")
                return (1, None)

        def write_to_hdfs(column_list, df):
            df = df.select(*column_list)
            df.write.format("hive").mode("append").saveAsTable(
                input_feed['target_db'] + "." + input_feed['target_table'])


        def iterate(request, initial_schema, final_schema, column_list, no_of_iter):
            res = request
            dfs = []
            counter = 0
            while 'nextRecordsUrl' in res:
                counter = counter + 1
                print(properties[env]["base_url"] + res['nextRecordsUrl'].split('/')[-1])
                url = properties[env]["base_url"] + res['nextRecordsUrl'].split('/')[-1]
                log_info(url)
                retcd, res = url_req('GET', headers=headers, url=url)
                if retcd == 1:
                    return (1, None)
                y = json.dumps(res)
                if 'nextRecordsUrl' not in res:
                    jtodf = hc.read.option('multiline', "true").schema(final_schema).json(sc.parallelize([y]))
                    dfs.append(jtodf.select("records"))
                    df = reduce(DataFrame.union, dfs)
                    df = df.withColumn("max_src_dt", lit(src_max_ts)).withColumn("load_dt", lit(dt_now))
                    write_to_hdfs(column_list, df)
                    break

                else:
                    jtodf = hc.read.option('multiline', "true").schema(initial_schema).json(sc.parallelize([y]))
                    dfs.append(jtodf.select("records"))
                    if counter % no_of_iter == 0:
                        df = reduce(DataFrame.union, dfs)
                        df = df.withColumn("max_src_dt", lit(src_max_ts)).withColumn("load_dt", lit(dt_now))
                        write_to_hdfs(column_list, df)
                        dfs = []

            return 0


        def process_load(properties, headers, input_feed, src_min_ts, src_max_ts, column_list, no_of_iter):

            payload = json.dumps({"q": input_feed['source_query'] + ' where ' + input_feed[
                'src_max_column'] + ' ' + '> ' + src_min_ts + 'Z' + ' and ' +
                                    input_feed['src_max_column'] + ' ' + '<= ' + src_max_ts + 'Z'})

            log_info(payload)
            retcd, res = url_req('POST', headers=headers, payload=payload, url=properties[env]["base_url"])

            if retcd == 1:
                #return_code = 1
                aif_meta.status = 'Stage Fail'
                log_error('DB to Stage is Fail for table {db}.{tbl} beccause of bad json response'.format(
                    db=input_feed['target_db'],
                    tbl=input_feed['target_table']))

            if res['totalSize'] == 0:
                stg_tbl_loc = get_table_location(input_feed['target_db'], input_feed['target_table'], properties[env])
                stg_tbl_loc = stg_tbl_loc + "/*"
                delete_hdfs_directory(stg_tbl_loc, True)
                return_code = 2
                aif_meta.status = 'Skipped Stage'
                return return_code

            json_dump = json.dumps(res)
            initial_df = hc.read.option('multiline', "true").json(sc.parallelize([json_dump]))
            initial_schema = initial_df.schema
            final_schema = initial_df.drop("nextRecordsUrl").schema

            records_intitial_df = initial_df.select("records")

            drop_table(input_feed['target_db'], input_feed['target_table'], hc, properties[env], True)
            stg_tbl_loc = get_table_location(input_feed['target_db'], input_feed['target_table'], properties[env])

            ddl_schema = records_intitial_df.schema.json()
            schema = sc._jvm.org.apache.spark.sql.types.DataType.fromJson(ddl_schema).toDDL()
            schema = schema + ", max_src_dt string, load_dt string"

            hc.sql('''create table {db}.{tbl}({schema}) stored as parquet location '{loc}' '''.format(
                db=input_feed['target_db'], tbl=input_feed['target_table'], schema=schema,
                loc=stg_tbl_loc))

            records_intitial_df = records_intitial_df.withColumn("max_src_dt", lit(src_max_ts)).withColumn("load_dt", lit(dt_now))

            write_to_hdfs(column_list, records_intitial_df)

            retcd = iterate(res, initial_schema, final_schema, column_list, no_of_iter)
            return retcd


        try:
            if input_feed['load_type'] == 'incremental' and target_mx_ts is not None:
                retcd = process_load(properties, headers, input_feed, target_mx_ts, src_max_ts, column_list, no_of_iter)


            elif input_feed['load_type'] == 'full' or target_mx_ts is None:
                retcd = process_load(properties, headers, input_feed, src_min_ts, src_max_ts, column_list, no_of_iter)


            if retcd == 1:
                return_code = 1
                aif_meta.status = 'Stage Fail'
                log_error('DB to Stage is Fail for table {db}.{tbl} beccause of bad json response'.format(
                    db=input_feed['target_db'],
                    tbl=input_feed['target_table']))

            stg_tbl_loc = get_table_location(input_feed['target_db'], input_feed['target_table'], properties[env])
            hc.sql('refresh table {db}.{tbl}'.format(db=input_feed['target_db'], tbl=input_feed['target_table']))
            hive_count = hc.read.table(
                '{db}.{tbl}'.format(db=input_feed['target_db'], tbl=input_feed['target_table'])).count()
            ret_size = run_cmd('hadoop fs -du -h -s {loc}'.format(loc=stg_tbl_loc))
            bytes_written = ret_size.stdout.split("  ")[0]
            aif_meta.target_count = hive_count
            aif_meta.data_size_mb = bytes_written
            aif_meta.status = 'Stage Success'
        except Exception as e:
            log_error(e)
            return_code = 1
            aif_meta.status = 'Stage Fail'
            log_error('DB to Stage is Fail for table {db}.{tbl}'.format(db=input_feed['target_db'],
                                                                        tbl=input_feed['target_table']))
        return return_code
    # this part is for running cognigy API project, endpoint value and Business operation are passing from input feed csv.
    elif project.lower() == 'cognigy':
        ret_stg_load = 0
        env = args.env.upper()
        

        if input_feed['Business_operation'] == 'cognigyai':
            ret_stg_load = stg_load_cognigy(sc, hc, aif_meta, properties, input_feed, args, tbl_exist_ind)
            
        else:
            log_error("Business Operation and endpoints are not as expected")

        return ret_stg_load
    # this part is for running Liveagent API project
    elif project.lower() == 'liveagent':
        ret_stg_load = 0
        env = args.env.upper()
        if input_feed['Business_operation'] == 'liveagentai':
            ret_stg_load = stg_load_liveagent(sc, hc, aif_meta, properties, input_feed, args, tbl_exist_ind)
        else:
            log_error("Business Operation and endpoints are not as expected")

        return ret_stg_load
    else:
        log_error("Unknown project specified: {}".format(project))
        return 1
