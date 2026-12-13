#!/bin/python
#####################################################
# File Name: acms_lake_table_adhoc.py
# Type: Pyspark
# Purpose: This script will add new column to table with updated schema
# Created: 18/09/2023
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
        .appName("New column in acms_claim_officer_allocation_daily table") \
        .config("hive.exec.dynamic.partition.mode", "nonstrict") \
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

    table_name = env_first + "_gi_lak_acms.acms_claim_officer_allocation_daily"
    table_location = "'/data/" + env + "/gi/storage/retention/lake/" + env_first + "_gi_lak_acms/acms_claim_officer_allocation_daily'"
    bkp_table_name = env_first + "_gi_lak_acms.acms_claim_officer_allocation_daily_cleanup"
    bkp_table_location = "'/data/" + env + "/gi/storage/retention/lake/" + env_first + "_gi_lak_acms/acms_claim_officer_allocation_daily_cleanup'"
    df_orig = spark.read.table(table_name)
    orig_table_count = df_orig.count()
    if orig_table_count !=0:
       spark.sql("drop table if exists " + bkp_table_name)
       os.system("hadoop fs -rm -r " + bkp_table_location + "/*")
       spark.sql("CREATE TABLE if not exists " + bkp_table_name + " (claim_number string,claim_type string,claim_status string,current_claim_officer_code string,current_claim_officer_name string,claim_sub_type string,insured_email_add string,linked_claim_number string,acms_catastrophe_code string,recovery_flag int,lodgement_channel string,notifier_type string,notifier_email string,who_received_notifications string,insd_phone_no string,file_name string,access_time string,modified_time string,load_dt string,src_ts string) USING PARQUET LOCATION " + bkp_table_location + "PARTITIONED BY (src_ts)")
       os.system("hadoop fs -cp " + table_location + "/* "  + bkp_table_location + "/")
       spark.sql("MSCK REPAIR TABLE " + bkp_table_name)
       spark.catalog.refreshTable(bkp_table_name)

    df_bkp = spark.read.table(bkp_table_name)
    bkp_table_count = df_bkp.count()

    if env != "prod":
        print("backup table count:" + str(bkp_table_count))
        print("orignal table count:" + str(orig_table_count))
    if bkp_table_count == orig_table_count:
        df_final = df_orig.withColumn("westpac_historical_claim",sf.lit(None))
    elif orig_table_count == 0:
        df_final = df_bkp.withColumn("westpac_historical_claim",sf.lit(None))
    else: print("do nothing")

    df_final.show(truncate=False)

    spark.udf.register('part_udf', partition_udf, returnType=StringType())
    spark.sql("drop table " + table_name)
    os.system("hadoop fs -rm -r " + table_location + "/*")
    spark.sql("CREATE TABLE if not exists " + table_name + "  (claim_number string,claim_type string,claim_status string,current_claim_officer_code string,current_claim_officer_name string,claim_sub_type string,insured_email_add string,linked_claim_number string,acms_catastrophe_code string,recovery_flag int,lodgement_channel string,notifier_type string,notifier_email string,who_received_notifications string,insd_phone_no string,westpac_historical_claim string,file_name string,access_time string,modified_time string,load_dt string,src_ts string) USING PARQUET LOCATION " + table_location + " PARTITIONED BY (src_ts)")
    spark.sql("MSCK REPAIR TABLE " + table_name)
    spark.catalog.refreshTable(table_name)
    df_final.write.format("parquet").partitionBy("src_ts").mode("append").saveAsTable(table_name)
    #df_final.createOrReplaceTempView("temp_table")
    #spark.sql("INSERT OVERWRITE TABLE "+ table_name + " partition(src_ts) select * from (select claim_number,claim_type,claim_status,current_claim_officer_code,current_claim_officer_name,claim_sub_type,insured_email_add,linked_claim_number,acms_catastrophe_code,recovery_flag,lodgement_channel,notifier_type,notifier_email,who_received_notifications,insd_phone_no,westpac_historical_claim,file_name,access_time,modified_time,load_dt, part_udf(load_dt,'yyyy-mm-dd','yyyy-mm') from temp_table) T");
    spark.sql("MSCK REPAIR TABLE " + table_name)
    spark.catalog.refreshTable(table_name)

if __name__ == '__main__':
    main()