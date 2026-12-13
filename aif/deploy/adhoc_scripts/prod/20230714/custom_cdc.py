#!/bin/python
#####################################################
# File Name: dbadm_adhoc.py
# Type: Pyspark
# Purpose: Script to add columns in _gi_lak_dwh.dbadm* lak tables.
# Created: 10/03/2023
# Last Updated: 10/03/2023
# Author: IDP Team
#####################################################
from pyspark.sql import SparkSession
import argparse, yaml
import sys, re, os, json
from pyspark.sql.functions import *
import pyspark.sql.functions as sf
from pyspark.sql.window import Window
from pyspark.sql.types import StringType
from pyspark.sql.functions import lit
from datetime import datetime


def main():
    print("Starting adhoc for dbadm lak tables")
    spark = SparkSession \
        .builder \
        .appName("dbadm_adhoc") \
        .enableHiveSupport() \
        .getOrCreate()

    log4jLogger = spark.sparkContext._jvm.org.apache.log4j
    app_logger = log4jLogger.LogManager.getLogger(__name__)

    parser = argparse.ArgumentParser()
    requiredNamed = parser.add_argument_group('required named arguments')
    requiredNamed.add_argument('--env', help='Provide environment [DEV, QA, PRD, UAT]', required=True)
    requiredNamed.add_argument('--type_of_load', help='Provide type_of_load [potclavcu_adhoc,potclavct_adhoc]',
                               required=True)
    requiredNamed.add_argument('--schema', help='Provide the schema details [dbadm]', required=True)
    requiredNamed.add_argument('--config_file',
                               help='Provide the config file name /dbadm_adhoc_dev.yaml, /dbadm_adhoc_qa.yaml',
                               required=True)
    args = parser.parse_args()

    env = args.env
    schema = args.schema.lower()
    env_first = env[0:1].lower()
    exec_dt = datetime.today().strftime('%Y%m%d')
    type_of_load = args.type_of_load

    properties = {}
    with open(args.config_file, 'r') as con:
        try:
            properties = yaml.safe_load(con)
        except yaml.YAMLError as exc:
            sys.exit(1)

    type_of_load_l = []
    for type_of_load_i in properties:
        type_of_load_l.append(type_of_load_i.lower())

    # parameters based on type of load
    if type_of_load in type_of_load_l:
        for env_i in properties[type_of_load.upper()].values():
            if schema == env_i["SCHEMA_DBADM"]:
                schema_used = env_i["SCHEMA_DBADM"]
            elif schema == env_i["SCHEMA_DIRECT"]:
                schema_used = env_i["SCHEMA_DIRECT"]
            else:
                schema_used = ""
            source_db_lak_dwh = env_i["SOURCE_DB_LAK_DWH"]
            target_db = env_i["TARGET_DB"]
            target_tbl = env_i["TARGET_TBL"]
            dic_config_file = env_i["CONFIG_FILE"]
            json_obj = json.load(open(str(dic_config_file), 'r'))
            config_dic = json_obj.get(type_of_load)

        # /dev/gi/storage/retention/lake/d_gi_lak_dwh/dbadm_potclavct
        table_details_u = source_db_lak_dwh + "/" + schema_used + "_" + target_tbl
        table_details_d = source_db_lak_dwh + "." + schema_used + "_" + target_tbl
        temp_folder = "/data/" + env + "/gi/storage/retention/lake/" + table_details_u + "_" + exec_dt
        folder = "/data/" + env + "/gi/storage/retention/lake/" + table_details_u
        drop_query = "drop table if exists " + table_details_d + "_" + exec_dt
        create_query_table = config_dic["create_query_table"]
        create_actual_table = config_dic["create_actual_table"]
        create_query = "CREATE TABLE if not exists " + table_details_d + "_" + exec_dt \
                       + create_query_table + "USING PARQUET LOCATION " + "'" + temp_folder + "'" + " PARTITIONED BY " + \
                       config_dic["partitioned_by"]
        create_actual = "CREATE TABLE if not exists " + table_details_d + create_actual_table + "USING PARQUET LOCATION "\
                        + "'" + folder + "'" + " PARTITIONED BY " + \
                        config_dic["partitioned_by"]
        print(create_query)
        print(create_actual)
        app_logger.info(str("create query is") + create_query)
        app_logger.info(str("drop query is") + drop_query)
        print("dropping")
        spark.sql(drop_query)
        print("creating")
        spark.sql(create_query)
        print("copying")
        os.system("hadoop fs -cp " + folder + "/* " + temp_folder + "/")
        print("repair")
        spark.sql("MSCK REPAIR TABLE " + table_details_d + "_" + exec_dt)
        spark.sql("MSCK REPAIR TABLE " + table_details_d)
        spark.catalog.refreshTable(table_details_d + "_" + exec_dt)
        print("read")
        dbadm_table = spark.read.table(table_details_d + "_" + exec_dt)
        dbadm_table_old = spark.read.table(table_details_d)
        dbadm_table_new = spark.read.table(table_details_d + "_new")  # Table having the FULL LOAD DETAILS
        print(dbadm_table_new.columns)
        print("count")
        dbadm_table_count = 1
        dbadm_table_old_count = 1
        dbadm_table_count = dbadm_table.count()
        print(dbadm_table_count)
        dbadm_table_old_count = dbadm_table_old.count()
        print(dbadm_table_old_count)
        if dbadm_table_count == dbadm_table_old_count:
            print("Starting processing.........")
            # Getting latest snapshot
            cd_pw = config_dic["partitionBy_window"].upper()
            oB_u = config_dic["orderBy"].upper()
            oB = config_dic["orderBy"]
            partitionBy_window = cd_pw.split(",")
            w = Window.partitionBy(*partitionBy_window).orderBy(
                sf.col(oB_u).desc())
            w1 = Window.partitionBy(*["PRIMARY_KEY"]).orderBy(sf.col(oB).desc())
            w2 = Window.partitionBy(*["PRIMARY_KEY_1"]).orderBy(sf.col(oB).desc())

            top_ver_intermediate_df = dbadm_table_new.select(row_number().over(w).alias('rank'),
                                                             *dbadm_table_new.columns).filter(col('rank') == 1)
            print("Rule1#")
            print(top_ver_intermediate_df.count())

            dbadm_table_new_primary_key = top_ver_intermediate_df.select(
                concat(*partitionBy_window).alias(
                    "PRIMARY_KEY")).distinct()

            dbadm_table_new_2 = dbadm_table_new

            dbadm_table_new_2 = dbadm_table_new_2.withColumn("PRIMARY_KEY_1",
                                                             concat(*partitionBy_window).cast(
                                                                 StringType()))
            dbadm_table_primary_key = dbadm_table.select(
                concat(*partitionBy_window).alias("PRIMARY_KEY_TEMP")).distinct()

            dbadm_table_primary_key_w = dbadm_table.withColumn("PRIMARY_KEY", concat(*partitionBy_window).cast(
                StringType()))

            dbadm_table_leftanti = dbadm_table_primary_key.join(dbadm_table_new_primary_key,
                                                                dbadm_table_primary_key.PRIMARY_KEY_TEMP == dbadm_table_new_primary_key.PRIMARY_KEY,
                                                                "leftanti")
            dbadm_table_new_leftanti = dbadm_table_leftanti.join(dbadm_table_primary_key_w,
                                                                 dbadm_table_leftanti.PRIMARY_KEY_TEMP == dbadm_table_primary_key_w.PRIMARY_KEY,
                                                                 "inner").select(
                dbadm_table_primary_key_w.columns)
            dbadm_table_new_leftanti.drop('PRIMARY_KEY')
            print("Rule2#")
            print(dbadm_table_new_leftanti.count())

            dbadm_table_primary_key_w_gt_1 = dbadm_table_primary_key_w.select(row_number().over(w1).alias('rank1'),
                                                                              *dbadm_table_primary_key_w.columns).filter(
                col('rank1') > 1)

            dbadm_table_inner = dbadm_table_primary_key.alias("i").join(dbadm_table_new_primary_key.alias("p"),
                                                                        sf.col("i.PRIMARY_KEY_TEMP") == sf.col(
                                                                            "p.PRIMARY_KEY"), "inner").select(
                "i.PRIMARY_KEY_TEMP")

            dbadm_table_gt_1 = dbadm_table_primary_key_w_gt_1.alias("i").join(dbadm_table_inner.alias("p"),
                                                                              sf.col("i.PRIMARY_KEY") == sf.col(
                                                                                  "p.PRIMARY_KEY_TEMP"),
                                                                              "inner").select(
                *[col('i.' + c) for c in dbadm_table_primary_key_w_gt_1.columns])

            dbadm_table_gt_1.drop("PRIMARY_KEY", "rank")
            ntop_ver_intermediate_df = dbadm_table_gt_1
            print("Rule3#")
            print(ntop_ver_intermediate_df.count())

            # dropping rank column
            top_ver_intermediate_df = top_ver_intermediate_df.drop('rank')
            ntop_ver_intermediate_df = ntop_ver_intermediate_df.drop('rank1')

            # dropping PRIMARY_KEY column
            ntop_ver_intermediate_df = ntop_ver_intermediate_df.drop('PRIMARY_KEY')
            dbadm_table_new_leftanti = dbadm_table_new_leftanti.drop('PRIMARY_KEY_1')
            dbadm_table_new_leftanti = dbadm_table_new_leftanti.drop("PRIMARY_KEY")

            # if source added new columns
            new_columns_flag = config_dic.get("new_columns_flag")
            if new_columns_flag == 'Y':
                new_columns = config_dic["new_columns"].split(",")
                for i in new_columns:
                    dbadm_table_new_leftanti = dbadm_table_new_leftanti.withColumn(i, lit(None))
                    ntop_ver_intermediate_df = ntop_ver_intermediate_df.withColumn(i, lit(None))

            # union of three dataframes
            print("top_ver_intermediate_df")
            print(top_ver_intermediate_df.printSchema())
            print("dbadm_table_new_leftanti")
            print(dbadm_table_new_leftanti.printSchema())
            print("ntop_ver_intermediate_df")
            print(ntop_ver_intermediate_df.printSchema())

            dbadm_table_df = ntop_ver_intermediate_df.unionByName(top_ver_intermediate_df).unionByName(
                dbadm_table_new_leftanti)
            dbadm_table_df = dbadm_table_df.dropDuplicates()
            fcnt = dbadm_table_df.count()
            print("final count ", fcnt)

            spark.sql("drop table " + table_details_d)
            os.system("hadoop fs -rm -r " + folder + "/*")
            spark.sql(create_actual)
            spark.catalog.refreshTable(table_details_d)

            # Writing the data to the hive table
            try:
                dbadm_table_df.write.format("parquet").partitionBy(*str("src_ts").split(",")).mode(
                    "append").saveAsTable(
                    table_details_d)

            except Exception as e:
                print(str(e))
                app_logger.error(__name__, str(e))
                sys.exit(1)
            finally:
                spark.catalog.refreshTable(table_details_d)

        else:
            sys.exit(1)

    else:
        sys.exit(1)


if __name__ == '__main__':
    main()