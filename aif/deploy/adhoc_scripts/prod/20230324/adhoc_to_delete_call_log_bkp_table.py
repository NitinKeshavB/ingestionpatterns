from pyspark.sql import SparkSession
from datetime import *
from pyspark.sql.functions import *
import argparse
import sys,os
import time

def main():
    spark = SparkSession \
        .builder \
        .appName("deleting call log backup") \
        .enableHiveSupport() \
        .getOrCreate()
    parser = argparse.ArgumentParser()
    requiredNamed = parser.add_argument_group('required named arguments')
    requiredNamed.add_argument('--env', help='environment values: ["dev","qa","uat","prod"]', required=True)
    args = parser.parse_args()
    env = args.env.lower()
    env_first = env[0:1]
    table_name = env_first + "_gi_lak_echi.call_log_bkp"
    table_location = "'/data/" + env + "/gi/storage/retention/lake/" + env_first + "_gi_lak_echi/call_log_bkp'"
    os.system("hadoop fs -rm -r " + table_location)
    spark.sql("drop table if exists " + table_name)

if __name__ == '__main__':
    main()