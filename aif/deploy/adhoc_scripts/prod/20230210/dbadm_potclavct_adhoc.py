#!/bin/python
#####################################################
# File Name: dbadm_potclavct_adhoc.py
# Type: Pyspark
# Purpose: Script to add columns in _gi_lak_dwh.dbadm_potclavct lak table.
# Created: 06/02/2023
# Last Updated: 06/02/2023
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
    print("Starting adhoc for potclavct lak table")
    spark = SparkSession \
        .builder \
        .appName("potclavct_adhoc") \
        .enableHiveSupport() \
        .getOrCreate()

    log4jLogger = spark.sparkContext._jvm.org.apache.log4j
    app_logger = log4jLogger.LogManager.getLogger(__name__)

    parser = argparse.ArgumentParser()
    requiredNamed = parser.add_argument_group('required named arguments')
    requiredNamed.add_argument('--env', help='Provide environment [DEV, QA, PRD, UAT]', required=True)
    requiredNamed.add_argument('--type_of_load', help='Provide type_of_load [potclavct_adhoc]', required=True)
    requiredNamed.add_argument('--schema', help='Provide the schema details [dbadm]', required=True)
    args = parser.parse_args()

    env = args.env
    schema = args.schema.lower()
    env_first = env[0:1].lower()
    exec_dt = datetime.today().strftime('%Y%m%d')

    # parameters based on type of load
    type_of_load = args.type_of_load
    if type_of_load == "potclavct_adhoc" and schema == "dbadm":
        # /dev/gi/storage/retention/lake/d_gi_lak_dwh/dbadm_potclavct
        table_details_u = "_gi_lak_dwh/" + schema + "_potclavct"
        table_details_d = "_gi_lak_dwh." + schema + "_potclavct"
        temp_folder = "/data/" + env + "/gi/storage/retention/lake/" + env_first + table_details_u + "_" + exec_dt
        folder = "/data/" + env + "/gi/storage/retention/lake/" + env_first + table_details_u
        drop_query = "drop table if exists " + env_first + table_details_d + "_" + exec_dt
        create_query = "CREATE TABLE if not exists " + env_first + table_details_d + "_" + exec_dt + " (    arch_flag STRING,   time_created STRING,   audit_term STRING,   audit_date STRING,   audit_time STRING,   audit_sanc STRING,   clam_ct_prefx STRING,   clam_ct_cmpny STRING,   clam_ct_brch STRING,   clam_ct_claim_no STRING,   clam_ct_remainder STRING,   accdt_no STRING,   vehicle_no STRING,   particip_no STRING,   claim_ref_no STRING,   claim_class STRING, claim_shr_perc STRING,   mmi_shr_amt STRING,   shr_insurer_code1 STRING,   shr_veh_code1 STRING,   shr_insurer_code2 STRING,   shr_veh_code2 STRING,   shr_insurer_code3 STRING,   shr_veh_code3 STRING,   shr_insurer_code4 STRING,   shr_veh_code4 STRING,   shr_insurer_code5 STRING,   shr_veh_code5 STRING,   shr_insurer_code6 STRING,   shr_veh_code6 STRING,   shr_insurer_code7 STRING,   shr_veh_code7 STRING,   shr_insurer_code8 STRING,   shr_veh_code8 STRING,   shr_insurer_code9 STRING,   shr_veh_code9 STRING,   shr_insurer_code10 STRING,   shr_veh_code10 STRING,   shr_insurer_code11 STRING,   shr_veh_code11 STRING,   shr_insurer_code12 STRING,   shr_veh_code12 STRING,   shr_insurer_code13 STRING,   shr_veh_code13 STRING,   shr_insurer_code14 STRING,   shr_veh_code14 STRING,   shr_insurer_code15 STRING,   shr_veh_code15 STRING,   emp_status STRING,   employer_name STRING,   occupation_code STRING,   econ_loss_flag STRING,   wkly_earn STRING,   prior_inj_flag STRING,   relative_comp_flag STRING,   rehab_code STRING,   rehab_plan_by_flag STRING,   rehab_plan_to_flag STRING,   litigation_flag STRING,   litigation_level STRING,   fatality_flag STRING,   date_death STRING,   liability_rej_flag STRING,   date_liability_rej STRING,   injury_code1 STRING,   injury_code2 STRING,   injury_code3 STRING,   injury_code4 STRING,   injury_code5 STRING,   legal_rep_flag STRING,   market_shr_perc STRING,   sharing_notice STRING,   name_cmpny STRING,   abbr_name STRING,   name_remainder STRING,   null_flag STRING,   nullify_date STRING,   claim_disposal_typ STRING,   nomdef_ref_no STRING,   liability_status STRING,   date_liability_dec STRING,   nomdef_claim_flag STRING,   date_court_decn STRING,   litigation_circum STRING,   date_claim_sat STRING,   mng_insurer_code STRING,   mng_ins_ref_no STRING,   shr_perc STRING,   claim_category STRING,   origl_close_date STRING,   hic_ref_no STRING,   follow_up STRING,   follow_up_date STRING,   section_34 STRING,   offer STRING,   offer_date STRING,   venue STRING,   cl_sol STRING,   section_37_date STRING,   reh_rs STRING,   demonstrable_inj STRING,   emp_status_stlm STRING,   occupation_stlm STRING,   rtn_to_work_indc STRING,   date_rtn_to_work STRING,   ltc_appl_flag STRING,   ltc_sbc_flag STRING,   ltc_cat STRING,   rej_reason STRING,   ltc_ref_no STRING,   ltc_status STRING,   int_app_dt STRING,   int_app_by STRING,   int_dec_dt STRING,   int_dec STRING,   int_rvw_app_dt STRING,   int_rvw_app_by STRING,   int_rvw_dec_dt STRING,   int_rvw_dec STRING,   int_end_dt STRING,   lt_app_dt STRING,   lt_app_by STRING,   lt_dec_dt STRING,   lt_dec STRING,   lt_rvw_app_dt STRING,   lt_rvw_app_by STRING,   lt_rvw_dec_dt STRING,   lt_rvw_dec STRING,   trvl_by_amb_flag STRING,   admit_hosp_flag STRING,   wear_seatb_flag STRING,   wear_helmet_flag STRING,   drugs_alchl_flag STRING,   marriage_code STRING,   intrpretr_flag STRING,   late_claim_stat STRING,   lt_acc_prc_iss_dt STRING,   occup_desc STRING,   nom_defndt_pct SMALLINT,   maa_rpt_ind STRING,   maa_rpt_date STRING,   mais_code STRING,   legal_rep_start_date STRING,   date_rtn_to_work_full STRING,   cdc_rep_update_ts STRING,   load_dt STRING , src_ts STRING )  USING PARQUET LOCATION '" + temp_folder + "' PARTITIONED BY (src_ts)"
        create_actual = "CREATE TABLE if not exists " + env_first + table_details_d + " ( arch_flag STRING,   time_created STRING,   audit_term STRING,   audit_date STRING,   audit_time STRING,   audit_sanc STRING,   clam_ct_prefx STRING,   clam_ct_cmpny STRING,   clam_ct_brch STRING,   clam_ct_claim_no STRING,   clam_ct_remainder STRING,   accdt_no STRING,   vehicle_no STRING,   particip_no STRING,   claim_ref_no STRING,   claim_class STRING, claim_shr_perc STRING,   mmi_shr_amt STRING,   shr_insurer_code1 STRING,   shr_veh_code1 STRING,   shr_insurer_code2 STRING,   shr_veh_code2 STRING,   shr_insurer_code3 STRING,   shr_veh_code3 STRING,   shr_insurer_code4 STRING,   shr_veh_code4 STRING,   shr_insurer_code5 STRING,   shr_veh_code5 STRING,   shr_insurer_code6 STRING,   shr_veh_code6 STRING,   shr_insurer_code7 STRING,   shr_veh_code7 STRING,   shr_insurer_code8 STRING,   shr_veh_code8 STRING,   shr_insurer_code9 STRING,   shr_veh_code9 STRING,   shr_insurer_code10 STRING,   shr_veh_code10 STRING,   shr_insurer_code11 STRING,   shr_veh_code11 STRING,   shr_insurer_code12 STRING,   shr_veh_code12 STRING,   shr_insurer_code13 STRING,   shr_veh_code13 STRING,   shr_insurer_code14 STRING,   shr_veh_code14 STRING,   shr_insurer_code15 STRING,   shr_veh_code15 STRING,   emp_status STRING,   employer_name STRING,   occupation_code STRING,   econ_loss_flag STRING,   wkly_earn STRING,   prior_inj_flag STRING,   relative_comp_flag STRING,   rehab_code STRING,   rehab_plan_by_flag STRING,   rehab_plan_to_flag STRING,   litigation_flag STRING,   litigation_level STRING,   fatality_flag STRING,   date_death STRING,   liability_rej_flag STRING,   date_liability_rej STRING,   injury_code1 STRING,   injury_code2 STRING,   injury_code3 STRING,   injury_code4 STRING,   injury_code5 STRING,   legal_rep_flag STRING,   market_shr_perc STRING,   sharing_notice STRING,   name_cmpny STRING,   abbr_name STRING,   name_remainder STRING,   null_flag STRING,   nullify_date STRING,   claim_disposal_typ STRING,   nomdef_ref_no STRING,   liability_status STRING,   date_liability_dec STRING,   nomdef_claim_flag STRING,   date_court_decn STRING,   litigation_circum STRING,   date_claim_sat STRING,   mng_insurer_code STRING,   mng_ins_ref_no STRING,   shr_perc STRING,   claim_category STRING,   origl_close_date STRING,   hic_ref_no STRING,   follow_up STRING,   follow_up_date STRING,   section_34 STRING,   offer STRING,   offer_date STRING,   venue STRING,   cl_sol STRING,   section_37_date STRING,   reh_rs STRING,   demonstrable_inj STRING,   emp_status_stlm STRING,   occupation_stlm STRING,   rtn_to_work_indc STRING,   date_rtn_to_work STRING,   ltc_appl_flag STRING,   ltc_sbc_flag STRING,   ltc_cat STRING,   rej_reason STRING,   ltc_ref_no STRING,   ltc_status STRING,   int_app_dt STRING,   int_app_by STRING,   int_dec_dt STRING,   int_dec STRING,   int_rvw_app_dt STRING,   int_rvw_app_by STRING,   int_rvw_dec_dt STRING,   int_rvw_dec STRING,   int_end_dt STRING,   lt_app_dt STRING,   lt_app_by STRING,   lt_dec_dt STRING,   lt_dec STRING,   lt_rvw_app_dt STRING,   lt_rvw_app_by STRING,   lt_rvw_dec_dt STRING,   lt_rvw_dec STRING,   trvl_by_amb_flag STRING,   admit_hosp_flag STRING,   wear_seatb_flag STRING,   wear_helmet_flag STRING,   drugs_alchl_flag STRING,   marriage_code STRING,   intrpretr_flag STRING,   late_claim_stat STRING,   lt_acc_prc_iss_dt STRING,   occup_desc STRING,   nom_defndt_pct SMALLINT,   maa_rpt_ind STRING,   maa_rpt_date STRING,   mais_code STRING,   legal_rep_start_date STRING,   date_rtn_to_work_full STRING,   cdc_rep_update_ts STRING,   no_vhcl_sharing STRING, shared_claim STRING, no_of_veh_shared STRING,min_impact STRING,fraud_ind STRING,risk_screening_outcome STRING,psych_factors STRING,load_dt STRING , src_ts STRING   ) USING PARQUET LOCATION '" + folder + "' PARTITIONED BY (src_ts)"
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
        spark.catalog.refreshTable(env_first + table_details_d + "_" + exec_dt)
        print("read")
        dbadm_potclavct = spark.read.table(env_first + table_details_d + "_" + exec_dt)
        dbadm_potclavct_old = spark.read.table(env_first + table_details_d)
        dbadm_potclavct_new = spark.read.table(
            env_first + table_details_d + "_new")  # Table having the FULL LOAD DETAILS
        print("count")
        dbadm_potclavct_count = 1
        dbadm_potclavct_old_count = 1
        dbadm_potclavct_count = dbadm_potclavct.count()
        print(dbadm_potclavct_count)
        dbadm_potclavct_old_count = dbadm_potclavct_old.count()
        print(dbadm_potclavct_old_count)
        if dbadm_potclavct_count == dbadm_potclavct_old_count:
            print("Starting processing.........")
            # Getting latest snapshot
            w = Window.partitionBy(*["clam_ct_prefx", "clam_ct_cmpny", "clam_ct_brch", "clam_ct_claim_no"]).orderBy(
                sf.col("cdc_rep_update_ts").desc())
            w1 = Window.partitionBy(*["CLAM_KEY"]).orderBy(sf.col("cdc_rep_update_ts").desc())
            w2 = Window.partitionBy(*["CLAM_KEY_1"]).orderBy(sf.col("cdc_rep_update_ts").desc())

            top_ver_intermediate_df = dbadm_potclavct_new.select(rank().over(w).alias('rank'),
                                                                 *dbadm_potclavct_new.columns).filter(col('rank') == 1)
            print(top_ver_intermediate_df.count())

            dbadm_potclavct_new_claim_key = top_ver_intermediate_df.select(
                concat(top_ver_intermediate_df.CLAM_CT_PREFX, top_ver_intermediate_df.CLAM_CT_CMPNY,
                       top_ver_intermediate_df.CLAM_CT_BRCH, top_ver_intermediate_df.CLAM_CT_CLAIM_NO).alias(
                    "CLAM_KEY")).distinct()
            dbadm_potclavct_new_2 = dbadm_potclavct_new
            dbadm_potclavct_new_2 = dbadm_potclavct_new_2.withColumn("CLAM_KEY_1",
                                                                     concat(dbadm_potclavct_new_2.CLAM_CT_PREFX,
                                                                            dbadm_potclavct_new_2.CLAM_CT_CMPNY,
                                                                            dbadm_potclavct_new_2.CLAM_CT_BRCH,
                                                                            dbadm_potclavct_new_2.CLAM_CT_CLAIM_NO).cast(
                                                                         StringType()))

            dbadm_potclavct_claim_key = dbadm_potclavct.select(
                concat(dbadm_potclavct.clam_ct_prefx, dbadm_potclavct.clam_ct_cmpny, dbadm_potclavct.clam_ct_brch,
                       dbadm_potclavct.clam_ct_claim_no).alias("CLAM_KEY_TEMP")).distinct()
            dbadm_potclavct_claim_key_w = dbadm_potclavct.withColumn("CLAM_KEY", concat(dbadm_potclavct.clam_ct_prefx,
                                                                                        dbadm_potclavct.clam_ct_cmpny,
                                                                                        dbadm_potclavct.clam_ct_brch,
                                                                                        dbadm_potclavct.clam_ct_claim_no).cast(
                StringType()))

            dbadm_potclavct_leftanti = dbadm_potclavct_claim_key.join(dbadm_potclavct_new_claim_key,
                                                                      dbadm_potclavct_claim_key.CLAM_KEY_TEMP == dbadm_potclavct_new_claim_key.CLAM_KEY,
                                                                      "leftanti")
            dbadm_potclavct_new_leftanti = dbadm_potclavct_leftanti.join(dbadm_potclavct_claim_key_w,
                                                                         dbadm_potclavct_leftanti.CLAM_KEY_TEMP == dbadm_potclavct_claim_key_w.CLAM_KEY,
                                                                         "inner").select(
                dbadm_potclavct_claim_key_w.columns)
            dbadm_potclavct_new_leftanti.drop('CLAM_KEY')
            print(dbadm_potclavct_new_leftanti.count())

            # dbadm_potclavct_new_2_gt_1 = dbadm_potclavct_new_2.select(rank().over(w2).alias('rank'),
            # *dbadm_potclavct_new_2.columns).filter(col('rank') > 1)
            dbadm_potclavct_claim_key_w_gt_1 = dbadm_potclavct_claim_key_w.select(rank().over(w1).alias('rank1'),
                                                                                  *dbadm_potclavct_claim_key_w.columns).filter(
                col('rank1') > 1)

            dbadm_potclavct_inner = dbadm_potclavct_claim_key.alias("i").join(dbadm_potclavct_new_claim_key.alias("p"),
                                                                              sf.col("i.CLAM_KEY_TEMP") == sf.col(
                                                                                  "p.CLAM_KEY"), "inner").select(
                "i.CLAM_KEY_TEMP")

            # dbadm_potclavct_gt_1 = dbadm_potclavct_new_2_gt_1.alias("i").join(dbadm_potclavct_claim_key_w_gt_1.alias("p"),sf.col("i.CLAM_KEY_1")==sf.col("p.CLAM_KEY"),"inner").select(*[col('p.' + c) for c in dbadm_potclavct_claim_key_w_gt_1.columns])
            dbadm_potclavct_gt_1 = dbadm_potclavct_claim_key_w_gt_1.alias("i").join(dbadm_potclavct_inner.alias("p"),
                                                                                    sf.col("i.CLAM_KEY") == sf.col(
                                                                                        "p.CLAM_KEY_TEMP"),
                                                                                    "inner").select(
                *[col('i.' + c) for c in dbadm_potclavct_claim_key_w_gt_1.columns])
            dbadm_potclavct_gt_1.drop("CLAM_KEY", "rank")
            ntop_ver_intermediate_df = dbadm_potclavct_gt_1
            print(ntop_ver_intermediate_df.count())

            # Columns to be added or updated in history dataframe
            columns_to_add = ["no_vhcl_sharing", "shared_claim", "no_of_veh_shared", "min_impact", "fraud_ind",
                              "risk_screening_outcome", "psych_factors"]
            for i in columns_to_add:
                dbadm_potclavct_new_leftanti = dbadm_potclavct_new_leftanti.withColumn(i,
                                                                                       lit(None).cast(StringType()))
                ntop_ver_intermediate_df = ntop_ver_intermediate_df.withColumn(i,
                                                                               lit(None).cast(StringType()))
            # dropping rank column
            top_ver_intermediate_df = top_ver_intermediate_df.drop('rank')
            ntop_ver_intermediate_df = ntop_ver_intermediate_df.drop('rank1')

            # dropping CLAM_KEY column
            ntop_ver_intermediate_df = ntop_ver_intermediate_df.drop('CLAM_KEY')
            dbadm_potclavct_new_leftanti = dbadm_potclavct_new_leftanti.drop('CLAM_KEY_1')
            dbadm_potclavct_new_leftanti = dbadm_potclavct_new_leftanti.drop("CLAM_KEY")

            # union of three dataframes
            print("top_ver_intermediate_df")
            print(top_ver_intermediate_df.printSchema())
            print("dbadm_potclavct_new_leftanti")
            print(dbadm_potclavct_new_leftanti.printSchema())
            print("ntop_ver_intermediate_df")
            print(ntop_ver_intermediate_df.printSchema())

            dbadm_potclavct_df = ntop_ver_intermediate_df.unionByName(top_ver_intermediate_df).unionByName(
                dbadm_potclavct_new_leftanti)
            dbadm_potclavct_df = dbadm_potclavct_df.dropDuplicates()

            fcnt = dbadm_potclavct_df.count()
            print("final count ", fcnt)

            spark.sql("drop table " + env_first + table_details_d)
            os.system("hadoop fs -rm -r " + folder + "/*")
            spark.sql(create_actual)
            spark.catalog.refreshTable(env_first + table_details_d)

            # Writing the data to the hive table
            try:
                dbadm_potclavct_df.write.format("parquet").partitionBy(*str("src_ts").split(",")).mode(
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