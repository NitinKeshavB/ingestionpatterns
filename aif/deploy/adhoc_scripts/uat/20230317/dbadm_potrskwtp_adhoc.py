#!/bin/python
#####################################################
# File Name: dbadm_potrskwtp_adhoc.py
# Type: Pyspark
# Purpose: Script to add columns in _gi_lak_dwh.dbadm_potrskwtp lak table.
# Created: 07/03/2023
# Last Updated: 07/03/2023
# Author: IDP Team
#####################################################
from pyspark.sql import SparkSession
import argparse
import sys, re, os
from pyspark.sql.functions import *
import pyspark.sql.functions as sf
from pyspark.sql.window import Window
from pyspark.sql.types import StringType
from pyspark.sql.functions import lit
from datetime import datetime


def main():
    print("Starting adhoc for potrskwtp lak table")
    spark = SparkSession \
        .builder \
        .appName("potrskwtp_adhoc") \
        .enableHiveSupport() \
        .getOrCreate()
    spark.sql("set spark.sql.parquet.enableVectorizedReader=false")

    log4jLogger = spark.sparkContext._jvm.org.apache.log4j
    app_logger = log4jLogger.LogManager.getLogger(__name__)

    parser = argparse.ArgumentParser()
    requiredNamed = parser.add_argument_group('required named arguments')
    requiredNamed.add_argument('--env', help='Provide environment [DEV, QA, PRD, UAT]', required=True)
    requiredNamed.add_argument('--type_of_load', help='Provide type_of_load [potrskwtp_adhoc]', required=True)
    requiredNamed.add_argument('--schema', help='Provide the schema details [dbadm]', required=True)
    args = parser.parse_args()

    env = args.env
    schema = args.schema.lower()
    env_first = env[0:1].lower()
    exec_dt = datetime.today().strftime('%Y%m%d')

    # parameters based on type of load
    type_of_load = args.type_of_load
    if type_of_load == "potrskwtp_adhoc" and schema == "dbadm":
        # /data/dev/gi/storage/retention/lake/d_gi_lak_dwh/dbadm_potrskwtp
        table_details_u = "_gi_lak_dwh/" + schema + "_potrskwtp"
        table_details_d = "_gi_lak_dwh." + schema + "_potrskwtp"
        temp_folder = "/data/" + env + "/gi/storage/retention/lake/" + env_first + table_details_u + "_" + exec_dt
        folder = "/data/" + env + "/gi/storage/retention/lake/" + env_first + table_details_u
        drop_query = "drop table if exists " + env_first + table_details_d + "_" + exec_dt
        create_query = "CREATE TABLE if not exists " + env_first + table_details_d + "_" + exec_dt + " ( arch_flag string, time_created string, risk_cmpny string, risk_brch string, risk_polcy string, risk_typ string, risk_remainder1 string, risk_cnote_typ string, risk_remainder2 string, risk_risk_no string, audit_term string, audit_date string, audit_time string, audit_sanc string, valid_flag string, date_effct string, date_term string, page_no string, head_no string, gen_no string, risk_class string, ratg_flag string, cnote_nolag string, mreg_prefx string, mreg_cmpny string, mreg_reg_no string, mreg_remainder string, cert_no string, owner string, address string, postcode string, risk_stat string, fleet string, yr_model string, veh_manuf string, veh_model string, rego_stat string, rta_id string, vin_no string, chassis string, eng_no string, rate_ind string, usage_typ string, ins_code string, tare string, eng_cap string, seat_cap string, prem_incr string, prem_decr string, dob string, ctrl_dgt string, shape string, campaign_no string, orig_reg string, gvm string, youngest_dob string, glass_nvic string, move_violation_ind string, at_fault_clm_ind string, irs_ind string, garaged_suburb string, orig_owner_ind string, glass_power string, rate_chart string, glass_weight string, dlr_in_stock string, reg_usage string, rta_use string, vin_flag string, rta_cust_id string, courtesy_name string, reg_end_date string, reg_duration smallint, assoc_business string, itc_flag string, stat_dec string, rating_code string, rms_rego_typ string, rms_rego_cond_i string, veh_id string, veh_typ string, veh_mdl_vari string, gear_typ string, plate_typ string, prim_colr_c string, secy_colr_c string, no_door string, rms_cust_typ string, rms_cust_cate string, prim_sex string, prim_birth_date string, sec_sex string, sec_birth_date string, next_renewal_term string, tran_no string, task_or_batch string, licence_no string, photo_card_no string, rms_override_user string, taxi_opt_in_code string, mileage int, yr_licence smallint, youngest_gender string, at_fault_ind string, lic_canc_susp string, other_insurance string, motor_ins_due string, insurer_code string, make_grp string, cdc_rep_update_ts string, load_dt string , src_ts string )  USING PARQUET LOCATION '" + temp_folder + "' PARTITIONED BY (src_ts)"
        create_actual = "CREATE TABLE if not exists " + env_first + table_details_d + " ( arch_flag string, time_created string, risk_cmpny string, risk_brch string, risk_polcy string, risk_typ string, risk_remainder1 string, risk_cnote_typ string, risk_remainder2 string, risk_risk_no string, audit_term string, audit_date string, audit_time string, audit_sanc string, valid_flag string, date_effct string, date_term string, page_no string, head_no string, gen_no string, risk_class string, ratg_flag string, cnote_nolag string, mreg_prefx string, mreg_cmpny string, mreg_reg_no string, mreg_remainder string, cert_no string, owner string, address string, postcode string, risk_stat string, fleet string, yr_model string, veh_manuf string, veh_model string, rego_stat string, rta_id string, vin_no string, chassis string, eng_no string, rate_ind string, usage_typ string, ins_code string, tare string, eng_cap string, seat_cap string, prem_incr string, prem_decr string, dob string, ctrl_dgt string, shape string, campaign_no string, orig_reg string, gvm string, youngest_dob string, glass_nvic string, move_violation_ind string, at_fault_clm_ind string, irs_ind string, garaged_suburb string, orig_owner_ind string, glass_power string, rate_chart string, glass_weight string, dlr_in_stock string, reg_usage string, rta_use string, vin_flag string, rta_cust_id string, courtesy_name string, reg_end_date string, reg_duration smallint, assoc_business string, itc_flag string, stat_dec string, rating_code string, rms_rego_typ string, rms_rego_cond_i string, veh_id string, veh_typ string, veh_mdl_vari string, gear_typ string, plate_typ string, prim_colr_c string, secy_colr_c string, no_door string, rms_cust_typ string, rms_cust_cate string, prim_sex string, prim_birth_date string, sec_sex string, sec_birth_date string, next_renewal_term string, tran_no string, task_or_batch string, rms_override_user string, taxi_opt_in_code string, mileage int, yr_licence smallint, youngest_gender string, at_fault_ind string, lic_canc_susp string, other_insurance string, motor_ins_due string, insurer_code string, make_grp string, cdc_rep_update_ts string, demerit_consent string, registered_owner string, licence_surname string, load_dt string , src_ts string   ) USING PARQUET LOCATION '" + folder + "' PARTITIONED BY (src_ts)"
        app_logger.info(str("create query is") + create_query)
        app_logger.info(str("drop query is") + drop_query)
        print("dropping")
        spark.sql(drop_query)
        print("creating")
        spark.sql(create_query)
        print("copying")
        os.system("hadoop fs -cp " + folder + "/* " + temp_folder + "/")
        print("repair")
        spark.sql("MSCK REPAIR TABLE " + env_first + table_details_d + "_" + exec_dt)
        spark.sql("MSCK REPAIR TABLE " + env_first + table_details_d)
        spark.catalog.refreshTable(env_first + table_details_d + "_" + exec_dt)
        print("read")
        dbadm_potrskwtp = spark.read.table(env_first + table_details_d + "_" + exec_dt)
        dbadm_potrskwtp_old = spark.read.table(env_first + table_details_d)
        dbadm_potrskwtp_new = spark.read.table(
            env_first + table_details_d + "_new")  # Table having the FULL LOAD DETAILS
        print("count")
        dbadm_potrskwtp_count = 1
        dbadm_potrskwtp_old_count = 1
        dbadm_potrskwtp_count = dbadm_potrskwtp.count()
        print(dbadm_potrskwtp_count)
        dbadm_potrskwtp_old_count = dbadm_potrskwtp_old.count()
        print(dbadm_potrskwtp_old_count)
        dbadm_potrskwtp_new_count = dbadm_potrskwtp_new.count()
        print(dbadm_potrskwtp_new_count)
        if dbadm_potrskwtp_count == dbadm_potrskwtp_old_count:
            print("Starting processing.........")
            # Getting latest snapshot
            w = Window.partitionBy(*["RISK_RISK_NO", "RISK_CMPNY", "RISK_BRCH", "RISK_POLCY", "RISK_TYP"]).orderBy(
                sf.col("cdc_rep_update_ts").desc())
            w1 = Window.partitionBy(*["RISK_KEY"]).orderBy(sf.col("cdc_rep_update_ts").desc())
            w2 = Window.partitionBy(*["RISK_KEY_1"]).orderBy(sf.col("cdc_rep_update_ts").desc())

            top_ver_intermediate_df = dbadm_potrskwtp_new.select(row_number().over(w).alias('rnum'),
                                                                 *dbadm_potrskwtp_new.columns).filter(col('rnum') == 1)

            print("Rule1:")
            print(top_ver_intermediate_df.count())

            dbadm_potrskwtp_new_risk_key = top_ver_intermediate_df.select(
                concat(top_ver_intermediate_df.RISK_RISK_NO, top_ver_intermediate_df.RISK_CMPNY,
                       top_ver_intermediate_df.RISK_BRCH, top_ver_intermediate_df.RISK_POLCY,
                       top_ver_intermediate_df.RISK_TYP).alias(
                    "RISK_KEY")).distinct()
            dbadm_potrskwtp_new_2 = dbadm_potrskwtp_new

            dbadm_potrskwtp_new_2 = dbadm_potrskwtp_new_2.withColumn("RISK_KEY_1",
                                                                     concat(dbadm_potrskwtp_new_2.RISK_RISK_NO,
                                                                            dbadm_potrskwtp_new_2.RISK_CMPNY,
                                                                            dbadm_potrskwtp_new_2.RISK_BRCH,
                                                                            dbadm_potrskwtp_new_2.RISK_POLCY,
                                                                            dbadm_potrskwtp_new_2.RISK_TYP).cast(
                                                                         StringType()))

            dbadm_potrskwtp_risk_key = dbadm_potrskwtp.select(
                concat(dbadm_potrskwtp.risk_risk_no, dbadm_potrskwtp.risk_cmpny, dbadm_potrskwtp.risk_brch,
                       dbadm_potrskwtp.risk_polcy, dbadm_potrskwtp.risk_typ).alias("RISK_KEY_TEMP")).distinct()
            dbadm_potrskwtp_risk_key_w = dbadm_potrskwtp.withColumn("RISK_KEY", concat(dbadm_potrskwtp.risk_risk_no,
                                                                                       dbadm_potrskwtp.risk_cmpny,
                                                                                       dbadm_potrskwtp.risk_brch,
                                                                                       dbadm_potrskwtp.risk_polcy,
                                                                                       dbadm_potrskwtp.risk_typ).cast(
                StringType()))

            dbadm_potrskwtp_leftanti = dbadm_potrskwtp_risk_key.join(dbadm_potrskwtp_new_risk_key,
                                                                     dbadm_potrskwtp_risk_key.RISK_KEY_TEMP == dbadm_potrskwtp_new_risk_key.RISK_KEY,
                                                                     "leftanti")
            print("Implementing Rule2: HISTORY-NEW")
            print(dbadm_potrskwtp_risk_key.count())
            print(dbadm_potrskwtp_new_risk_key.count())

            dbadm_potrskwtp_new_leftanti = dbadm_potrskwtp_leftanti.join(dbadm_potrskwtp_risk_key_w,
                                                                         dbadm_potrskwtp_leftanti.RISK_KEY_TEMP == dbadm_potrskwtp_risk_key_w.RISK_KEY,
                                                                         "inner").select(
                dbadm_potrskwtp_risk_key_w.columns)
            dbadm_potrskwtp_new_leftanti.drop('RISK_KEY')

            print("Implementing Rule2 : HISTORY-LEFT ANTI")
            print(dbadm_potrskwtp_risk_key_w.count())
            print(dbadm_potrskwtp_leftanti.count())

            print("Rule2:")
            print(dbadm_potrskwtp_new_leftanti.count())

            dbadm_potrskwtp_risk_key_w_gt_1 = dbadm_potrskwtp_risk_key_w.select(row_number().over(w1).alias('rnum1'),
                                                                                *dbadm_potrskwtp_risk_key_w.columns).filter(
                col('rnum1') > 1)

            dbadm_potrskwtp_inner = dbadm_potrskwtp_risk_key.alias("i").join(dbadm_potrskwtp_new_risk_key.alias("p"),
                                                                             sf.col("i.RISK_KEY_TEMP") == sf.col(
                                                                                 "p.RISK_KEY"), "inner").select(
                "i.RISK_KEY_TEMP")

            dbadm_potrskwtp_gt_1 = dbadm_potrskwtp_risk_key_w_gt_1.alias("i").join(dbadm_potrskwtp_inner.alias("p"),
                                                                                   sf.col("i.RISK_KEY") == sf.col(
                                                                                       "p.RISK_KEY_TEMP"),
                                                                                   "inner").select(
                *[col('i.' + c) for c in dbadm_potrskwtp_risk_key_w_gt_1.columns])
            dbadm_potrskwtp_gt_1.drop("RISK_KEY", "rnum")
            ntop_ver_intermediate_df = dbadm_potrskwtp_gt_1

            print("Rule3:")
            print(ntop_ver_intermediate_df.count())

            # Columns to be removed in history dataframe
            columns_to_remove = ["licence_no", "photo_card_no"]
            for i in columns_to_remove:
                dbadm_potrskwtp_new_leftanti = dbadm_potrskwtp_new_leftanti.drop(i)
                ntop_ver_intermediate_df = ntop_ver_intermediate_df.drop(i)

            # Columns to be added or updated in history dataframe - STRING
            columns_to_add = ["demerit_consent", "registered_owner", "licence_surname"]
            for i in columns_to_add:
                dbadm_potrskwtp_new_leftanti = dbadm_potrskwtp_new_leftanti.withColumn(i,
                                                                                       lit(None).cast(StringType()))
                ntop_ver_intermediate_df = ntop_ver_intermediate_df.withColumn(i,
                                                                               lit(None).cast(StringType()))
            # dropping rank column
            top_ver_intermediate_df = top_ver_intermediate_df.drop('rnum')
            ntop_ver_intermediate_df = ntop_ver_intermediate_df.drop('rnum1')

            # dropping RISK_KEY column
            ntop_ver_intermediate_df = ntop_ver_intermediate_df.drop('RISK_KEY')
            dbadm_potrskwtp_new_leftanti = dbadm_potrskwtp_new_leftanti.drop('RISK_1')
            dbadm_potrskwtp_new_leftanti = dbadm_potrskwtp_new_leftanti.drop("RISK_KEY")

            # drop duplicates
            dbadm_potrskwtp_new_leftanti = dbadm_potrskwtp_new_leftanti.dropDuplicates()
            ntop_ver_intermediate_df = ntop_ver_intermediate_df.dropDuplicates()

            # [Column Order]
            list_columns_order = ["arch_flag", "time_created", "risk_cmpny", "risk_brch", "risk_polcy", "risk_typ",
                                  "risk_remainder1", "risk_cnote_typ", "risk_remainder2", "risk_risk_no", "audit_term",
                                  "audit_date", "audit_time", "audit_sanc", "valid_flag", "date_effct", "date_term",
                                  "page_no", "head_no", "gen_no", "risk_class", "ratg_flag", "cnote_nolag",
                                  "mreg_prefx", "mreg_cmpny", "mreg_reg_no", "mreg_remainder", "cert_no", "owner",
                                  "address", "postcode", "risk_stat", "fleet", "yr_model", "veh_manuf", "veh_model",
                                  "rego_stat", "rta_id", "vin_no", "chassis", "eng_no", "rate_ind", "usage_typ",
                                  "ins_code", "tare", "eng_cap", "seat_cap", "prem_incr", "prem_decr", "dob",
                                  "ctrl_dgt", "shape",
                                  "campaign_no", "orig_reg", "gvm", "youngest_dob", "glass_nvic", "move_violation_ind",
                                  "at_fault_clm_ind", "irs_ind",
                                  "garaged_suburb", "orig_owner_ind", "glass_power", "rate_chart", "glass_weight",
                                  "dlr_in_stock", "reg_usage",
                                  "rta_use", "vin_flag", "rta_cust_id", "courtesy_name", "reg_end_date", "reg_duration",
                                  "assoc_business", "itc_flag", "stat_dec",
                                  "rating_code", "rms_rego_typ", "rms_rego_cond_i", "veh_id", "veh_typ", "veh_mdl_vari",
                                  "gear_typ", "plate_typ", "prim_colr_c", "secy_colr_c", "no_door",
                                  "rms_cust_typ", "rms_cust_cate", "prim_sex", "prim_birth_date", "sec_sex",
                                  "sec_birth_date", "next_renewal_term", "tran_no", "task_or_batch",
                                  "rms_override_user", "taxi_opt_in_code",
                                  "mileage", "yr_licence", "youngest_gender", "at_fault_ind", "lic_canc_susp",
                                  "other_insurance",
                                  "motor_ins_due", "insurer_code", "make_grp", "cdc_rep_update_ts", "demerit_consent",
                                  "registered_owner", "licence_surname", "load_dt", "src_ts"]

            dbadm_potrskwtp_new_leftanti = dbadm_potrskwtp_new_leftanti.select(*(list_columns_order))
            ntop_ver_intermediate_df = ntop_ver_intermediate_df.select(*(list_columns_order))

            dbadm_potrskwtp_df = ntop_ver_intermediate_df.unionByName(top_ver_intermediate_df).unionByName(
                dbadm_potrskwtp_new_leftanti)

            dbadm_potrskwtp_df = dbadm_potrskwtp_df.dropDuplicates()

            dbadm_potrskwtp_df = dbadm_potrskwtp_df.select(*(list_columns_order))

            fcnt = dbadm_potrskwtp_df.count()
            print("final count ", fcnt)

            spark.sql("drop table " + env_first + table_details_d)
            os.system("hadoop fs -rm -r " + folder + "/*")
            spark.sql(create_actual)
            spark.catalog.refreshTable(env_first + table_details_d)

            # Writing the data to the hive table
            try:
                dbadm_potrskwtp_df.write.format("parquet").partitionBy(*str("src_ts").split(",")).mode(
                    "append").saveAsTable(
                    env_first + table_details_d)
                pass
            except Exception as e:
                print(str(e))
                app_logger.error(__name__, str(e))
                sys.exit(1)
            finally:
                spark.catalog.refreshTable(env_first + table_details_d)

        else:
            sys.exit(1)


if __name__ == '__main__':
    main()