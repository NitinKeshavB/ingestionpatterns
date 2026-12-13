#!/bin/python
#####################################################
# File Name: echi_data_fix_adhoc.py
# Type: Pyspark
# Purpose: This script will reload call_log table with updated schema
# Created: 24/02/2023
# Author: IDP Team
#####################################################
from pyspark.sql import SparkSession
from datetime import *
from pyspark.sql.types import IntegerType, StringType, DoubleType, BooleanType, StructField, StructType, TimestampType , DecimalType , ShortType
from pyspark.sql.functions import *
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

def partition_udf(derive_from):
    py_format_func = lambda x: sub('jjj', '%j', sub('dd', '%d', sub('mm', '%m',sub('yyyy', '%Y',x.lower()))))
    py_format_func1 = lambda x: sub('dd', '%-d', sub('mm', '%-m',sub('yyyy', '%Y',x.lower())))
    f = py_format_func('yyyy-mm-dd')
    t = py_format_func1('yyyy-mm')
    return datetime.strptime(str(derive_from).split()[0], f).strftime(t)

def main():
    spark = SparkSession \
        .builder \
        .appName("ECHI data fix job") \
        .enableHiveSupport() \
        .getOrCreate()
    parser = argparse.ArgumentParser()
    requiredNamed = parser.add_argument_group('required named arguments')
    requiredNamed.add_argument('--env', help='environment values: ["dev","qa","uat","prod"]', required=True)
    log4jLogger = spark.sparkContext._jvm.org.apache.log4j
    app_logger = log4jLogger.LogManager.getLogger(__name__)
    args = parser.parse_args()
    env = args.env.lower()
    env_first = env[0:1]
    table_name = env_first + "_gi_lak_echi.call_log"
    table_location = "'/data/" + env + "/gi/storage/retention/lake/" + env_first + "_gi_lak_echi/call_log'"
    bkp_table_name = env_first + "_gi_lak_echi.call_log_bkp"
    bkp_table_location = "'/data/" + env + "/gi/storage/retention/lake/" + env_first + "_gi_lak_echi/call_log_bkp'"
    spark.sql("CREATE TABLE if not exists " + bkp_table_name + " (callid string,acwtime string,ansholdtime string,consulttime string,disptime string,duration string,segstart string,segstart_utc string,segstop string,segstop_utc string,talktime string,netintime string,origholdtime string,queuetime string,ringtime string,orig_attrib_id string,ans_attrib_id string,obs_attrib_id string,dispivector string,dispsplit string,firstivector string,split1 string,split2 string,split3 string,tkgrp string,eq_locid string,orig_locid string,ans_locid string,obs_locid string,uui_len string,assist string,audio string,conference string,da_queued string,holdabn string,malicious string,observingcall string,transferred string,agt_released string,acd string,disposition string,disppriority string,held string,segment string,ansreason string,origreason string,dispsklevel string,event1 string,event2 string,event3 string,event4 string,event5 string,event6 string,event7 string,event8 string,event9 string,ucid string,dispvdn string,eqloc string,firstvdn string,origlogin string,anslogin string,lastobserver string,dialed_num string,calling_pty string,lastdigits string,lastcwc string,calling_ii string,cwc1 string,cwc2 string,cwc3 string,cwc4 string,cwc5 string,vdn2 string,vdn3 string,vdn4 string,vdn5 string,vdn6 string,vdn7 string,vdn8 string,vdn9 string,interuptdel string,agentsurplus string,agentskilllevel string,prefskilllevel string,icrresent string,icrpullreason string, file_name STRING, access_time STRING, modified_time STRING, load_dt STRING, file_dt int) USING PARQUET LOCATION " + bkp_table_location)
    os.system("hadoop fs -cp " + table_location + "/* " + bkp_table_location + "/")
    spark.catalog.refreshTable(bkp_table_name)
    df_bkp = spark.read.table(bkp_table_name)
    df_orig = spark.read.table(table_name)
    bkp_table_count = df_bkp.count()
    orig_table_count = df_orig.count()
    if bkp_table_count == orig_table_count:
        part_udf = udf(lambda z: partition_udf(z), StringType())
        df_bkp = df_bkp.withColumn("src_ts",part_udf(col("load_dt")))\
            .withColumn("file_dt", concat(substring(col('file_name'), 15, 4),substring(col('file_name'), 20, 2),substring(col('file_name'), 23, 2)).cast('int'))
        df_echi_old = df_bkp.filter("file_dt <= 20220304")
        df_echi_new = df_bkp.filter("file_dt > 20220304")
        df_echi_new_renamed = reduce(lambda df_echi_new, idx: df_echi_new.withColumnRenamed(list(df_echi_new.schema.names)[idx],
                                                                                        list(df_echi_new.schema.names)[idx] + '_prec'),
                                 range(len(list(df_echi_new.schema.names))),
                                 df_echi_new)
        df_echi_new_reordered = df_echi_new_renamed.withColumnRenamed("callid_prec","callid").withColumnRenamed("acwtime_prec","acwtime")\
            .withColumnRenamed("ansholdtime_prec","ansholdtime").withColumnRenamed("consulttime_prec","consulttime").withColumnRenamed("disptime_prec","disptime")\
            .withColumnRenamed("duration_prec","duration").withColumnRenamed("segstart_prec","segstart").withColumnRenamed("segstart_utc_prec","segstart_utc")\
            .withColumnRenamed("segstop_prec","segstop").withColumnRenamed("segstop_utc_prec","segstop_utc").withColumnRenamed("talktime_prec","talktime")\
            .withColumnRenamed("netintime_prec","netintime").withColumnRenamed("origholdtime_prec","origholdtime").withColumnRenamed("queuetime_prec","queuetime")\
            .withColumnRenamed("ringtime_prec","ringtime").withColumnRenamed("orig_attrib_id_prec","tenant_num").withColumnRenamed("ans_attrib_id_prec","ecd_num")\
            .withColumnRenamed("obs_attrib_id_prec","dispivector").withColumnRenamed("dispivector_prec","dispsplit").withColumnRenamed("dispsplit_prec","firstivector")\
            .withColumnRenamed("firstivector_prec","split1").withColumnRenamed("split1_prec","split2").withColumnRenamed("split2_prec","split3")\
            .withColumnRenamed("split3_prec","tkgrp").withColumnRenamed("tkgrp_prec","eq_locid").withColumnRenamed("eq_locid_prec","orig_locid")\
            .withColumnRenamed("orig_locid_prec","ans_locid").withColumnRenamed("ans_locid_prec","obs_locid").withColumnRenamed("obs_locid_prec","uui_len")\
            .withColumnRenamed("uui_len_prec","assist").withColumnRenamed("assist_prec","audio").withColumnRenamed("audio_prec","conference")\
            .withColumnRenamed("conference_prec","da_queued").withColumnRenamed("da_queued_prec","holdabn").withColumnRenamed("holdabn_prec","malicious")\
            .withColumnRenamed("malicious_prec","observingcall").withColumnRenamed("observingcall_prec","transferred").withColumnRenamed("transferred_prec","agt_released")\
            .withColumnRenamed("agt_released_prec","acd").withColumnRenamed("acd_prec","disposition").withColumnRenamed("disposition_prec","disppriority")\
            .withColumnRenamed("disppriority_prec","held").withColumnRenamed("held_prec","segment").withColumnRenamed("segment_prec","ansreason")\
            .withColumnRenamed("ansreason_prec","origreason").withColumnRenamed("origreason_prec","dispsklevel").withColumnRenamed("dispsklevel_prec","event1")\
            .withColumnRenamed("event1_prec","event2").withColumnRenamed("event2_prec","event3").withColumnRenamed("event3_prec","event4")\
            .withColumnRenamed("event4_prec","event5").withColumnRenamed("event5_prec","event6").withColumnRenamed("event6_prec","event7")\
            .withColumnRenamed("event7_prec","event8").withColumnRenamed("event8_prec","event9").withColumnRenamed("event9_prec","ecd_control")\
            .withColumnRenamed("ucid_prec","ecd_info").withColumnRenamed("dispvdn_prec","ucid").withColumnRenamed("eqloc_prec","dispvdn")\
            .withColumnRenamed("firstvdn_prec","eqloc").withColumnRenamed("origlogin_prec","firstvdn").withColumnRenamed("anslogin_prec","origlogin")\
            .withColumnRenamed("lastobserver_prec","anslogin").withColumnRenamed("dialed_num_prec","lastobserver").withColumnRenamed("calling_pty_prec","dialed_num")\
            .withColumnRenamed("lastdigits_prec","calling_pty").withColumnRenamed("lastcwc_prec","lastdigits").withColumnRenamed("calling_ii_prec","lastcwc")\
            .withColumnRenamed("cwc1_prec","calling_ii").withColumnRenamed("cwc2_prec","cwc1").withColumnRenamed("cwc3_prec","cwc2")\
            .withColumnRenamed("cwc4_prec","cwc3").withColumnRenamed("cwc5_prec","cwc4").withColumnRenamed("vdn2_prec","cwc5")\
            .withColumnRenamed("vdn3_prec","vdn2").withColumnRenamed("vdn4_prec","vdn3").withColumnRenamed("vdn5_prec","vdn4")\
            .withColumnRenamed("vdn6_prec","vdn5").withColumnRenamed("vdn7_prec","vdn6").withColumnRenamed("vdn8_prec","vdn7")\
            .withColumnRenamed("vdn9_prec","vdn8").withColumnRenamed("interuptdel_prec","vdn9").withColumnRenamed("agentsurplus_prec","asaiuui")\
            .withColumnRenamed("agentskilllevel_prec","interuptdel").withColumnRenamed("prefskilllevel_prec","agentsurplus").withColumnRenamed("icrresent_prec","agentskilllevel")\
            .withColumnRenamed("icrpullreason_prec","prefskilllevel").withColumn("icrresent",lit(None)).withColumn("icrpullreason",lit(None))\
            .withColumn("orig_attrib_id",lit(None)).withColumn("ans_attrib_id",lit(None)).withColumn("obs_attrib_id",lit(None))\
            .withColumn("ecd_str",lit(None)).withColumnRenamed("access_time_prec","access_time").withColumnRenamed("modified_time_prec","modified_time")\
            .withColumnRenamed("file_name_prec","file_name").withColumnRenamed("load_dt_prec","load_dt").withColumnRenamed("src_ts_prec","src_ts").drop("file_dt_prec")
        df_echi_old_reordered = df_echi_old.withColumnRenamed("interuptdel","asaiuui").withColumnRenamed("agentsurplus","interuptdel")\
            .withColumnRenamed("agentskilllevel","agentsurplus").withColumnRenamed("prefskilllevel","agentskilllevel")\
            .withColumnRenamed("icrresent","prefskilllevel").withColumnRenamed("icrpullreason","icrresent").withColumn("icrpullreason",lit(None))\
            .withColumn("ecd_str",lit(None)).withColumn("ecd_control",lit(None)).withColumn("ecd_info",lit(None))\
            .withColumn("tenant_num",lit(None)).withColumn("ecd_num",lit(None)).drop("file_dt")
        spark.sql("drop table if exists " + table_name)
        spark.sql("CREATE TABLE if not exists " + table_name + " (callid STRING, acwtime STRING, ansholdtime STRING, consulttime STRING, disptime STRING, duration STRING, segstart STRING, segstart_utc STRING, segstop STRING, segstop_utc STRING, talktime STRING, netintime STRING, origholdtime STRING, queuetime STRING, ringtime STRING, tenant_num STRING, ecd_num STRING, dispivector STRING, dispsplit STRING, firstivector STRING, split1 STRING, split2 STRING, split3 STRING, tkgrp STRING, eq_locid STRING, orig_locid STRING, ans_locid STRING, obs_locid STRING, uui_len STRING, assist STRING, audio STRING, conference STRING, da_queued STRING, holdabn STRING, malicious STRING, observingcall STRING, transferred STRING, agt_released STRING, acd STRING, disposition STRING, disppriority STRING, held STRING, segment STRING, ansreason STRING, origreason STRING, dispsklevel STRING, event1 STRING, event2 STRING, event3 STRING, event4 STRING, event5 STRING, event6 STRING, event7 STRING, event8 STRING, event9 STRING, ecd_control string, ecd_info string, ucid STRING, dispvdn STRING, eqloc STRING, firstvdn STRING, origlogin STRING, anslogin STRING, lastobserver STRING, dialed_num STRING, calling_pty STRING, lastdigits STRING, lastcwc STRING, calling_ii STRING, cwc1 STRING, cwc2 STRING, cwc3 STRING, cwc4 STRING, cwc5 STRING, vdn2 STRING, vdn3 STRING, vdn4 STRING, vdn5 STRING, vdn6 STRING, vdn7 STRING, vdn8 STRING, vdn9 STRING, asaiuui STRING, interuptdel STRING, agentsurplus STRING, agentskilllevel STRING, prefskilllevel STRING, icrresent STRING, icrpullreason STRING, orig_attrib_id STRING, ans_attrib_id STRING, obs_attrib_id STRING, ecd_str STRING, file_name STRING, access_time STRING, modified_time STRING, load_dt STRING, src_ts STRING) USING PARQUET LOCATION " + table_location + " PARTITIONED BY (src_ts)")
        df_final = spark.sql("select * from " + table_name + " where 1 = 2")
        df_final = df_final.unionByName(df_echi_new_reordered)
        df_final = df_final.unionByName(df_echi_old_reordered)
        os.system("hadoop fs -rm -r " + table_location + "/*")
        df_final.write.format("parquet").partitionBy("src_ts").mode("append").saveAsTable(table_name)
        spark.catalog.refreshTable(table_name)

if __name__ == '__main__':
    main()