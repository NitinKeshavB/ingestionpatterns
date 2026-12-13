#!/bin/python
#####################################################
# File Name: echi_data_fix_adhoc.py
# Type: Pyspark
# Purpose: This script will reload call_log table with updated schema
# Created: 28/08/2023
# Author: IDP Team
#####################################################
from pyspark.sql import SparkSession
from datetime import *
from pyspark.sql.types import IntegerType, StringType, DoubleType, BooleanType, StructField, StructType, TimestampType , DecimalType , ShortType
import pyspark.sql.functions as sf
import argparse
import sys,os
import time
from re import sub

reload(sys)
sys.setdefaultencoding('utf-8')

def date_time_now():
    return datetime.now().strftime('%Y-%m-%d %H:%M:%S')

def log_error(err):
    print("LOG :" + date_time_now() + ": ERROR : " + str(err))

def partition_udf(derive_from, format_from, format_to):
    py_format_func = lambda x: sub('jjj', '%j', sub('dd', '%d', sub('mm', '%m',sub('yyyy', '%Y',x.lower()))))
    py_format_func1 = lambda x: sub('dd', '%-d', sub('mm', '%-m',sub('yyyy', '%Y',x.lower())))
    f = py_format_func(format_from)
    t = py_format_func1(format_to)
    return datetime.strptime(str(derive_from).split()[0], f).strftime(t)

def main():
    spark = SparkSession \
        .builder \
        .appName("ECHI data fix job") \
        .config("hive.exec.dynamic.partition.mode", "nonstrict") \
        .enableHiveSupport() \
        .getOrCreate()
    parser = argparse.ArgumentParser()
    requiredNamed = parser.add_argument_group('required named arguments')
    requiredNamed.add_argument('--env', help='environment values: ["dev","qa","uat","prod"]', required=True)
    requiredNamed.add_argument('--start_date', help='Provide date [e.g. 2023-08-29]', required=True)
    log4jLogger = spark.sparkContext._jvm.org.apache.log4j
    app_logger = log4jLogger.LogManager.getLogger(__name__)
    args = parser.parse_args()
    env = args.env.lower()
    env_first = env[0:1]
    start_date = args.start_date
    table_name = env_first + "_gi_lak_echi.call_log"
    table_name_dwh = env_first + "_gi_lak_echi.call_log_dwh"
    table_location = "'/data/" + env + "/gi/storage/retention/lake/" + env_first + "_gi_lak_echi/call_log'"
    bkp_table_name = env_first + "_gi_lak_echi.call_log_bkp"
    bkp_table_location = "'/data/" + env + "/gi/storage/retention/lake/" + env_first + "_gi_lak_echi/call_log_bkp'"
    spark.sql("drop table if exists " + bkp_table_name)
    os.system("hadoop fs -rm -r " + bkp_table_location + "/*")
    spark.sql("CREATE TABLE if not exists " + bkp_table_name + " (callid string,acwtime string,ansholdtime string,consulttime string,disptime string,duration string,segstart string,segstart_utc string,segstop string,segstop_utc string,talktime string,netintime string,origholdtime string,queuetime string,ringtime string,tenant_num string,ecd_num string,dispivector string,dispsplit string,firstivector string,split1 string,split2 string,split3 string,tkgrp string,eq_locid string,orig_locid string,ans_locid string,obs_locid string,uui_len string,assist string,audio string,conference string,da_queued string,holdabn string,malicious string,observingcall string,transferred string,agt_released string,acd string,disposition string,disppriority string,held string,segment string,ansreason string,origreason string,dispsklevel string,event1 string,event2 string,event3 string,event4 string,event5 string,event6 string,event7 string,event8 string,event9 string,ecd_control string,ecd_info string,ucid string,dispvdn string,eqloc string,firstvdn string,origlogin string,anslogin string,lastobserver string,dialed_num string,calling_pty string,lastdigits string,lastcwc string,calling_ii string,cwc1 string,cwc2 string,cwc3 string,cwc4 string,cwc5 string,vdn2 string,vdn3 string,vdn4 string,vdn5 string,vdn6 string,vdn7 string,vdn8 string,vdn9 string,asaiuui string,interuptdel string,agentsurplus string,agentskilllevel string,prefskilllevel string,icrresent string,icrpullreason string,orig_attrib_id string,ans_attrib_id string,obs_attrib_id string,ecd_str string,access_time string,modified_time string,file_name string,load_dt string,src_ts string) USING PARQUET LOCATION " + bkp_table_location + "PARTITIONED BY (src_ts)")
    os.system("hadoop fs -cp " + table_location + "/* " + bkp_table_location + "/")
    spark.sql("MSCK REPAIR TABLE " + bkp_table_name)
    spark.catalog.refreshTable(bkp_table_name)
    df_bkp = spark.read.table(bkp_table_name)
    df_orig = spark.read.table(table_name)
    bkp_table_count = df_bkp.count()
    orig_table_count = df_orig.count()
    print("backup table count:" + str(bkp_table_count))
    print("orignal table count:" + str(orig_table_count))
    if bkp_table_count == orig_table_count:
        df_orig_filter = df_orig.filter(df_orig["segstart"] >= start_date)
        df_dwh =spark.read.table(table_name_dwh).drop("file_name")
        df_dwh =df_dwh.withColumn("access_time",sf.col("load_dt"))\
            .withColumn("modified_time",sf.col("load_dt"))\
            .withColumnRenamed("batchname","file_name")\
            .withColumn("segstart", sf.from_unixtime(sf.unix_timestamp(sf.col("segstart"), "ddMMMyyyy:HH:mm:ss"),"yyyy-MM-dd:HH:mm:ss"))\
            .withColumn("segstart_utc", sf.from_unixtime(sf.unix_timestamp(sf.col("segstart_utc"), "ddMMMyyyy:HH:mm:ss"),"yyyy-MM-dd:HH:mm:ss"))\
            .withColumn("segstop", sf.from_unixtime(sf.unix_timestamp(sf.col("segstop"), "ddMMMyyyy:HH:mm:ss"),"yyyy-MM-dd:HH:mm:ss"))\
            .withColumn("segstop_utc", sf.from_unixtime(sf.unix_timestamp(sf.col("segstop_utc"), "ddMMMyyyy:HH:mm:ss"),"yyyy-MM-dd:HH:mm:ss"))
        echi_call_log_df = df_dwh.unionByName(df_orig_filter)
        spark.udf.register('part_udf', partition_udf, returnType=StringType())
        os.system("hadoop fs -rm -r " + table_location + "/*")
        spark.sql("MSCK REPAIR TABLE " + table_name)
        spark.catalog.refreshTable(table_name)
        echi_call_log_df.createOrReplaceTempView("temp_table")
        spark.sql("insert into table "+ table_name + " partition(src_ts) select * from (select callid,acwtime,ansholdtime,consulttime,disptime,duration,segstart,segstart_utc,segstop,segstop_utc,talktime,netintime,origholdtime,queuetime,ringtime,tenant_num,ecd_num,dispivector,dispsplit,firstivector,split1,split2,split3,tkgrp,eq_locid,orig_locid,ans_locid,obs_locid,uui_len,assist,audio,conference,da_queued,holdabn,malicious,observingcall,transferred,agt_released,acd,disposition,disppriority,held,segment,ansreason,origreason,dispsklevel,event1,event2,event3,event4,event5,event6,event7,event8,event9,ecd_control,ecd_info,ucid,dispvdn,eqloc,firstvdn,origlogin,anslogin,lastobserver,dialed_num,calling_pty,lastdigits,lastcwc,calling_ii,cwc1,cwc2,cwc3,cwc4,cwc5,vdn2,vdn3,vdn4,vdn5,vdn6,vdn7,vdn8,vdn9,asaiuui,interuptdel,agentsurplus,agentskilllevel,prefskilllevel,icrresent,icrpullreason,orig_attrib_id,ans_attrib_id,obs_attrib_id,ecd_str,file_name,access_time,modified_time,load_dt, part_udf(load_dt,'yyyy-mm-dd','yyyy-mm') from temp_table)");
        spark.sql("MSCK REPAIR TABLE " + table_name)
        spark.catalog.refreshTable(table_name)

if __name__ == '__main__':
    main()