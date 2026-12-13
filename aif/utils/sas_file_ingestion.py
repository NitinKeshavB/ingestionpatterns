#!/usr/bin/python

import argparse
import yaml
import os
import sys
from subprocess import Popen, PIPE, STDOUT
from pyspark.sql import SparkSession
from src.utils import Storage
from src.utils.Storage import *

sys.path.append("src.zip")

def argument_parser():
    parser = argparse.ArgumentParser(
        description="Provide the necessary arguments for the ingestion script.",
        epilog="Usage example: \n spark-submit ingestion.py --run_date <YYYYMMDD or 'latest'> --file_names <file1 file2 ...> --ingestion_dict_file <path to YAML> --env <environment>",
    )
    parser.add_argument('--run_date', help="Run date in 'latest' or 'YYYYMMDD' format")
    parser.add_argument('--file_names', nargs='+', help="File names to copy")
    parser.add_argument('--ingestion_dict_file', required=True, help="Path to the YAML configuration file")
    parser.add_argument('--env', required=True, help="Environment name (e.g., QA, PROD)")
    parser.add_argument('--storage_conf', required=True, help="Please provide storage configuration YAML file [/user/xyz/abc.yml]")
    parser.add_argument('--create_trigger', action='store_true', help="Flag to create a trigger file")
    return parser.parse_args()

def run_cmd(cmd):
    p = Popen(cmd, shell=True, stdin=PIPE, stdout=PIPE, stderr=STDOUT, close_fds=True, encoding="utf-8", bufsize=-1, env=dict(os.environ))
    print(f"LOG :cmd({cmd})")
    stdout, stderr = p.communicate()
    s_return = p.returncode
    if s_return != 0:
        print(f"return code {s_return}\nError executing command [{cmd}]\nstderr: [{stderr}]\nstdout: [{stdout}]")
    else:
        print(f"return code {s_return}\nstderr: [{stderr}]")
    return s_return, stdout, stderr

def copy_file_to_hdfs(file_name, latest_file, target_path):
    subdir = "unbilled" if "unbill" in file_name.lower() else "aal_summary"
    run_cmd(f"hadoop fs -copyFromLocal -f {latest_file} {target_path}/{subdir}/{file_name}.csv")

def start_process(run_date, file_names, source_path, target_path):
    for file_name in file_names:
        if run_date.isdigit():
            file_path = f"{source_path}/{file_name}_{run_date}.csv"
            if os.path.exists(file_path):
                copy_file_to_hdfs(file_name, file_path, target_path)
            else:
                print(f"Error: no matching file for {file_name}_{run_date}.csv")
        elif run_date == "latest":
            latest_file = None
            latest_date = 0
            for file in os.listdir(source_path):
                if file.startswith(f"{file_name}_") and file.endswith(".csv"):
                    file_date = file.split("_")[-1].split(".")[0]
                    name_parts = file.split("_")
                    if len(file_date) == 8 and file_date.isdigit() and "_".join(name_parts[:-1]) == file_name:
                        current_date = int(file_date)
                        if current_date > latest_date:
                            latest_file = os.path.join(source_path, file)
                            latest_date = current_date
            if latest_file:
                copy_file_to_hdfs(file_name, latest_file, target_path)
            else:
                print(f"Error: no matching file for {file_name}_yyyymmdd.csv")

def extract_paths_from_columns_obj(columns_obj, file_names):
    paths = {}
    for file_name in file_names:
        if "unbill" in file_name.lower():
            source_path = columns_obj['SAS']['UNBILLED']['BASE_LOCATION']
            target_path = columns_obj['SAS']['UNBILLED']['TARGET_LOCATION']
        else:
            source_path = columns_obj['SAS']['AAL_SUMMARY']['BASE_LOCATION']
            target_path = columns_obj['SAS']['AAL_SUMMARY']['TARGET_LOCATION']
        paths[file_name] = (source_path, target_path)
    return paths

def create_trigger(columns_obj):
    target_path = columns_obj['SAS']['AAL_SUMMARY']['TARGET_LOCATION']
    print(f"Target location {target_path}")
    run_cmd(f"hdfs dfs -touchz {target_path}/aal_summary/done.OK")
    run_cmd(f"hdfs dfs -chmod 777 {target_path}/aal_summary/done.OK")

def main():
    args = argument_parser()
    print("Printing system arguments")
    print(sys.argv)

    spark = SparkSession.builder.master("yarn").appName("ingestion").enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel("INFO")
    sc = spark.sparkContext
    hc = spark
    env = args.env.upper()

    if args.storage_conf:
        with open(args.storage_conf, "r") as con:
            try:
                storage_env_prop = yaml.safe_load(con)
            except yaml.YAMLError as exc:
                sys.exit(f"Error: loading YAML failed {args.storage_conf}")
        cloud_storage = next(iter(storage_env_prop))
        storage_prop = storage_env_prop.get(cloud_storage)
        if storage_prop and storage_env_prop.get(cloud_storage).get(env):
            storage_prop.update(storage_env_prop.get(cloud_storage).get(env))
        else:
            sys.exit("Error: storage properties configuration is missing required keys")
        storage_prop.update({"sc": sc, "hc": hc})
        storage_function = cloud_storage.capitalize() + "Storage"
        try:
            storage_var = getattr(Storage, storage_function)
            storage = storage_var(cloud_storage, storage_prop)
        except TypeError as e:
            sys.exit(f"Error: Root key of storage property is incorrect: {str(e)}")

    with open(args.ingestion_dict_file, "r") as file:
        columns_obj = yaml.safe_load(file)
        if storage.storage_name:
            columns_obj = storage.append_storage_driver(columns_obj, find=storage_env_prop.get(cloud_storage).get("path_pattern"), file_type="yaml", url_type=storage.driver_url_datahub)

    columns_obj = columns_obj[env]
    print(columns_obj['SAS'])

    if args.create_trigger:
        create_trigger(columns_obj)
    else:
        if not args.run_date or not args.file_names:
            raise Exception("Error: Both run_date and file_names must be provided for SAP")
        paths = extract_paths_from_columns_obj(columns_obj, args.file_names)
        for file_name in args.file_names:
            source_path, target_path = paths[file_name]
            if not os.path.exists(source_path):
                raise Exception(f"Error: Source path {source_path} does not exist")
            if args.run_date != "latest" and (not args.run_date.isdigit() or len(args.run_date) != 8):
                raise Exception("Error: For the second argument, pass a valid run date in 'YYYYMMDD' format, or 'latest' for the most recent date")
            if not args.file_names:
                raise Exception("Error: No filenames passed, specify filenames to copy")
            start_process(args.run_date, [file_name], source_path, target_path)

    spark.stop()

if __name__ == "__main__":
    main()
