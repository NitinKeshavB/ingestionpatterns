#!/bin/python
#####################################################
# File Name: backup_acms_lake_table_adhoc.py
# Type: Pyspark
# Purpose: Script to add 10 new columns in acms_claim_flag lake table.
# Created: 16/01/2023
# Last Updated: 20/01/2023
# Author: IDP Team
#####################################################
import os
import json
import logging
import argparse

from datetime import datetime
from pyspark.sql import SparkSession
from subprocess import Popen, PIPE, STDOUT


logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s: [%(levelname)s]: %(name)s: %(message)s")


def run_cmd(cmd, method='communicate', shell=True, stdin=PIPE, stdout=PIPE, stderr=STDOUT, close_fds=True):
    process = Popen(cmd, shell=shell, stdin=stdin, stdout=stdout, stderr=stderr, close_fds=close_fds,
                    universal_newlines=True, bufsize=-1, env=dict(os.environ))
    if method is None:
        return process
    stdout, stderr = getattr(process, method)()
    logger.info("Executing the command " + str(cmd))
    if process.returncode != 0:
        logger.info("DEBUG_INFO: Error running cmd " + str(cmd))
        logger.info("DEBUG_INFO: Return Code " + str(process.returncode))
        logger.info("DEBUG_INFO: stderr is " + str(stderr))
        logger.info("DEBUG_INFO: stdout is " + str(stdout))

    else:
        logger.info("DEBUG_INFO: Successful running cmd " + str(cmd))
        logger.info("DEBUG_INFO: Return Code " + str(process.returncode))
        logger.info("DEBUG_INFO: stderr is " + str(stderr))
        logger.info("DEBUG_INFO: stdout is " + str(stdout))
    return stdout


def re_insert_data_to_org_table(spark, db_name, bck_table, table_name, config_dic):
    col_list = config_dic[table_name]["col_list"]
    logger.info("Inserting data back into original table")
    insert_dml = '''INSERT OVERWRITE table {db}.{tbl} select {col_list} from {bck_db}.{bck_tbl}''' .format(db=db_name,
                                                                      tbl=table_name,
                                                                      col_list=col_list,
                                                                      bck_db=db_name,
                                                                      bck_tbl=bck_table)
    logger.info("Re insert table statement ::{}".format(insert_dml))
    spark.sql(insert_dml)
    logger.info("Re inserting data to original table with new columns completed")
    repair_st = "MSCK REPAIR TABLE {}.{}".format(db_name, table_name)
    spark.sql(repair_st)
    spark.catalog.refreshTable("{}.{}".format(db_name, table_name))
    logger.info("Refreshed table")


def insert_data_to_bckp_table(spark, db_name, bck_table, table_name):
    logger.info("Inserting data into backup table")
    insert_lake = "INSERT OVERWRITE TABLE {db}.{bck_tbl} " \
                  "select * from {db}.{tbl}".format(bck_tbl=bck_table, db=db_name, tbl=table_name)
    logger.info("Insert table statement ::{}".format(insert_lake))
    spark.sql(insert_lake)
    bck_repair_st = "MSCK REPAIR TABLE {}.{}".format(db_name, bck_table)
    #spark.sql(bck_repair_st)
    spark.catalog.refreshTable("{}.{}".format(db_name, bck_table))
    logger.info("Refreshed table")


def create_backup_table(spark, env, db_name, table_name, config_dic):
    logger.info("Executing create backup table")
    org_folder = '/data/{}/gi/storage/retention/lake/{}/{}/'.format(env, db_name, table_name)
    logger.info("lake current folder name {}".format(org_folder))
    bck_dt = datetime.now().strftime(format='%Y%m%d')
    bck_tbl_name = table_name + '_bkp' + bck_dt
    backup_folder = '/data/{}/gi/storage/retention/lake/{}/{}/'.format(env, db_name, bck_tbl_name)
    logger.info("Backup folder name {}".format(backup_folder))

    # Create backup folder
    '''logger.info("Creating backup folder")
    crt_bck_folder = "hdfs dfs -mkdir {}".format(backup_folder)
    logger.debug("Create backup folder command :: {}".format(crt_bck_folder))
    run_cmd(crt_bck_folder)
    '''

    ddl_st = config_dic[table_name]["backup_ddl_query"]
    backup_ddl_st = ddl_st.format(db_name=db_name, tbl_name=bck_tbl_name, tbl_loc=backup_folder)
    logger.info("Backup ddl statement :: {}".format(backup_ddl_st))

    # Create table with  backup folder location
    logger.info("Executing backup ddl statement")
    spark.sql(backup_ddl_st)
    return bck_tbl_name


def drop_and_clean_table(spark, env, db_name, table_name):
    logger.info("Dropping original table, removing data in location")
    org_folder = '/data/{}/gi/storage/retention/lake/{}/{}/'.format(env, db_name, table_name)
    drop_st = "drop table {}.{}".format(db_name, table_name)
    logger.info("Drop table statement:: {}".format(drop_st))
    spark.sql(drop_st)
    dlt_org_folder = "hdfs dfs -rm -r {}*".format(org_folder)
    logger.info("Delete HDFS path of original table command :: {}".format(dlt_org_folder))
    run_cmd(dlt_org_folder)
    logger.info("HDFS path was deleted")
    #os.system("hadoop fs -rm -r " + org_folder + "*")
    #spark.sql("MSCK REPAIR TABLE " + env_first + "_gi_hub_policy.mstr_policy_"+exec_dt)
    #spark.catalog.refreshTable(table_name)
    #spark.sql("drop table " + env_first + "_gi_hub_policy.mstr_policy")
    #os.system("hadoop fs -rm -r " + folder + "/*")
    #spark.sql(create_actual)
    #spark.catalog.refreshTable(env_first + "_gi_hub_policy.mstr_policy")


def sanity_check(spark, db_name, bck_tbl_name, table_name):
    bck_tbl_df = spark.read.table('{}.{}'.format(db_name, bck_tbl_name))
    bck_tbl_cnt = bck_tbl_df.count()

    org_tbl_df = spark.read.table('{}.{}'.format(db_name, table_name))
    org_tbl_cnt = org_tbl_df.count()

    return bck_tbl_cnt, org_tbl_cnt


def create_new_table(spark, env, db_name, table_name, config_dic):
    org_folder = '/data/{}/gi/storage/retention/lake/{}/{}/'.format(env, db_name, table_name)
    ddl_st = config_dic[table_name]["new_table_ddl_query"]
    new_ddl_st = ddl_st.format(db_name=db_name, tbl_name=table_name, tbl_loc=org_folder)
    logger.info("New create table statement::{}".format(new_ddl_st))
    spark.sql(new_ddl_st)


def create_spark_session(application_name):
    spark = SparkSession.builder\
                        .appName(application_name)\
                        .enableHiveSupport()\
                        .getOrCreate()

    spark.sql("set optimize.sort.dynamic.partitionining=true")
    spark.sql("set hive.exec.dynamic.partition.mode=nonstrict")
    spark.sql("set hive.exec.dynamic.partition=true")
    spark.sql("set hive.enforce.bucketing=false")
    spark.sql("set hive.vectorized.execution.enabled=true")
    spark.sql("set hive.enforce.sorting=false")
    spark.sql("set mapreduce.map.memory.mb=9000")
    spark.sql("set mapreduce.map.java.opts=-Xmx7200m")
    spark.sql("set mapreduce.reduce.memory.mb=10000")
    spark.sql("set mapreduce.reduce.java.opts=-Xmx10240m")
    spark.sql("set hive.exec.max.dynamic.partitions.pernode=1000")

    return spark


def parse_cmd_args():
    cmd_parser = argparse.ArgumentParser(description="Arg parsesr")
    cmd_parser.add_argument("env", help="Environment name")
    cmd_parser.add_argument("db_name", help="Database name")
    cmd_parser.add_argument("table_name", help="Table name")
    cmd_parser.add_argument("config_file", help="Dictionary config file")
    cmd_args = cmd_parser.parse_args()

    return cmd_args


def adhoc_main():

    # Read command line arguments
    args = parse_cmd_args()
    env = args.env
    db_name = args.db_name
    table_name = args.table_name
    conf_dic_file = args.config_file

    # Read config dic file
    conf_dic = json.load(open(str(conf_dic_file), 'r'))

    spark = create_spark_session("Lake acms_claim_officer_allocation_daily table backup script")
    spark.conf.set("spark.sql.hive.convertMetastoreParquet", "false")
    logger.info("Spark session created")

    bck_tbl_name = create_backup_table(spark, env, db_name, table_name, conf_dic)
    insert_data_to_bckp_table(spark, db_name, bck_tbl_name, table_name)

    bck_tbl_cnt, org_tbl_cnt = sanity_check(spark, db_name, bck_tbl_name, table_name)

    if bck_tbl_cnt == org_tbl_cnt:
        drop_and_clean_table(spark, env, db_name, table_name)
        create_new_table(spark, env, db_name, table_name, conf_dic)
        re_insert_data_to_org_table(spark, db_name, bck_tbl_name, table_name, conf_dic)
    else:
        logger.error("Count mismatch exiting without dropping table")
    spark.stop()

if __name__ == '__main__':
    adhoc_main()