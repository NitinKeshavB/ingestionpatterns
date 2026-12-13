#!/usr/bin/python

import argparse
import datetime
import yaml
import os
import sys
import time
from subprocess import Popen, PIPE, STDOUT
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import lit
from functools import reduce
from src.utils import Storage
from src.utils.Storage import *
from src.utils.df_utils import log_error, log_info, log_warn

sys.path.append("src.zip")


# parses all the inline arguments
def argument_parser():
    parser = argparse.ArgumentParser(
        description="Provide the necessary arguments. See the example below",
        epilog="Usage example: \n spark-submit ingestion.py --src_folder <provide absolute path for source folder> --target_folder <provide absolute path for target folder> --trigger_file <provide absolute path for trigger file> --data_file <provide name of the data file>",
    )
    parser.add_argument(
        "--domain",
        action="store",
        help="Specify the domain for which you want to ingest the files <BEF, SAP, SAS>",
    )
    parser.add_argument("--ingestion_dict_file", action="store")
    parser.add_argument("--env", action="store")
    parser.add_argument("--input_feed", action="store")
    parser.add_argument("--dict_file", action="store")
    parser.add_argument("--create_trigger", action="store_true")
    parser.add_argument("--check_trigger", action="store_true")
    parser.add_argument("--delete_trigger", action="store_true")
    parser.add_argument("--delete_base_files", action="store_true")
    parser.add_argument("--move_target_files", action="store_true")
    parser.add_argument("--ingest_files", action="store_true")
    parser.add_argument("--input_date", action="store", default="")
    parser.add_argument("--hour", action="store", default=1)
    parser.add_argument("--multi_file", action="store", default="N")
    parser.add_argument("--storage_conf", help="Please provide storage configuration yaml file [/user/xyz/abc.yml]",
                        required=True, )
    args = parser.parse_args()
    return args


def run_cmd(cmd):
    p = Popen(
        cmd,
        shell=True,
        stdin=PIPE,
        stdout=PIPE,
        stderr=STDOUT,
        close_fds=True,
        encoding="utf-8",
        bufsize=-1,
        env=dict(os.environ),
    )
    print("LOG :cmd(%s)" % (cmd))
    stdout, stderr = p.communicate()
    s_return = p.returncode
    if s_return != 0:
        print("return code " + str(p.returncode))
        print("Error executing command [%s]" % cmd)
        print("stderr: [%s]" % stderr)
        print("stdout: [%s]" % stdout)
    else:
        print("return code " + str(p.returncode))
        print("stderr: [%s]" % stderr)
        print("command [%s]" % cmd)
        print("stdout: [%s]" % stdout)
    return s_return, stdout, stderr


def merge_multiple(files, base_location, prefix, target_location, spark, fs, path):
    print("LOG : Merge Files to be processed ")
    multiple = sorted(
        [each for each in files if each.startswith(prefix)], reverse=False
    )
    dfs = []
    for each_file in multiple:
        df = (
            spark.read.format("csv")
            .options(header="true")
            .options(delimiter="|")
            .option("encoding", "UTF-8")
            .load(os.path.join("file:///" + base_location, each_file))
        )
        df = df.withColumn("filename", lit(each_file))
        print(df.head())
        dfs.append(df)
    finaldf = reduce(DataFrame.unionAll, dfs)
    csv_location = os.path.join(target_location, "data")
    if fs.exists(path(csv_location)):
        fs.delete(path(csv_location))
    finaldf.coalesce(1).write.format("com.databricks.spark.csv").option(
        "header", "true"
    ).option("emptyValue", "").save(csv_location)
    list_status = fs.listStatus(path(csv_location))
    file_name = [
        file.getPath().getName()
        for file in list_status
        if file.getPath().getName().startswith("part")
    ][0]
    fs.rename(
        path(csv_location + "/" + file_name), path(target_location + "/" + multiple[-1])
    )
    fs.delete(path(csv_location))
    return [multiple[-1]]


def ingest_files(dictionary, fs, path, input_date, hour, multi_file, spark):
    print("LOG : Ingesting Files from Base location to target Location")
    unique_files = []
    errors_occurred = False  # Flag to track if any errors occurred

    for each_table in dictionary:
        try:
            properties = dictionary.get(each_table)

            if properties.get("enable") is True:
                files = []
                base_location = properties.get("base_location")
                log_info("base_location %s " % base_location)
                target_location = properties.get("target_location")
                log_info("target_location %s " % target_location)
                trigger_file_prefix = properties.get("trigger_file_prefix")
                trigger_file_extension = properties.get("trigger_file_extension")
                file_format = properties.get("file_format")
                designated_trigger = properties.get("designated_trigger")
                trigger_append_date = properties.get("trigger_append_date")
                file_append_date = properties.get("file_append_date")
                days_difference = int(properties.get("days_difference"))
                file_prefix = properties.get("file_prefix")
                stage = properties.get("stage", None)
                time_format = properties.get("time_format")
                last_processed = target_location + "/last_processed"
                log_info("last_processed %s " % last_processed)

                try:
                    list_status = fs.listStatus(path(last_processed))
                    latest_file_name = [
                        file.getPath().getName()
                        for file in list_status
                        if file.getPath().getName().startswith(file_prefix[:4].upper())
                    ]
                except Exception as e:
                    log_error(f"Error listing status of last processed: {e}")
                    errors_occurred = True
                    continue

                if stage is not None:
                    trigger_file_prefix = trigger_file_prefix + stage + "_"

                if input_date == "":
                    input_date = str(
                        (
                                datetime.datetime.now()
                                - datetime.timedelta(days=days_difference)
                        ).strftime(time_format)
                    )

                if trigger_append_date is True and multi_file.lower() == "n":
                    trigger_file_prefix = trigger_file_prefix + input_date
                    log_info("trigger_file_prefix %s " % trigger_file_prefix)

                print("Checking files in base location for designated trigger...")
                try:
                    for each_file in os.listdir(base_location):
                        if each_file.startswith(trigger_file_prefix) and each_file.endswith(trigger_file_extension):
                            if designated_trigger:
                                filename = each_file.replace(trigger_file_extension, file_format.lower())
                                files.append(filename)
                            else:
                                filename = f"{file_prefix}{file_format.lower()}"
                                files.append(filename)
                except Exception as e:
                    log_error(f"Error accessing base location files: {e}")
                    errors_occurred = True
                    continue

                log_info("files %s " % files)
                flag = True  # If we reach this point, the trigger file was found
                if file_prefix[:4].lower() == "bcab":
                    try:
                        today_files = sorted(
                            [
                                each
                                for each in files
                                if each.startswith(file_prefix)
                                   and each > max(latest_file_name, default="")
                            ],
                            reverse=False, )
                        if not today_files:
                            raise Exception("Trigger file not found at base location")
                        else:
                            log_info("Today files: %s " % today_files)
                            merge_multiple(today_files, base_location, file_prefix, target_location, spark, fs, path, )
                    except Exception as e:
                        log_error(f"Error processing BCAB files: {e}")
                        errors_occurred = True
                        continue
                else:
                    unique_files.extend(files)
                    for each_file in unique_files:
                        try:
                            # before copying, make sure you have read permissions on all the files in the base location
                            print(f"Copying file: {each_file}")
                            fs.copyFromLocalFile(
                                path("file://%s/%s" % (base_location, each_file)), path(target_location)
                            )
                        except Exception as e:
                            log_error(f"Error copying file {each_file}: {e}")
                            errors_occurred = True
                            continue

        except Exception as e:
            log_error(f"Error processing table {each_table}: {e}")
            errors_occurred = True

    if errors_occurred:
        print("File ingestion encountered errors.")
    else:
        print("File ingestion completed successfully.")


def create_trigger(properties, fs, path):
    for each_table in properties:
        target_location = properties.get(each_table).get("target_location")
        trigger_file = target_location + "/done.OK"
        fs.createNewFile(path(trigger_file))
        break


def check_trigger(fs, path, properties, hour):
    flag = False
    t_end = int(time.time()) + int(60 * 60 * float(hour))
    while not flag and int(time.time()) < t_end:
        for each_table in properties:
            target_location = properties.get(each_table).get("target_location")
            content = fs.listStatus(path(target_location))
            for each_file in content:
                if str(each_file.getPath()).endswith("done.OK"):
                    flag = True
            break
    if not flag:
        raise Exception("done.OK Trigger file not found")


def delete_trigger(dictionary, fs, path):
    for each_table in dictionary:
        properties = dictionary.get(each_table)
        enable_value = properties.get("enable")
        if enable_value is True:
            target_location = properties.get("target_location")
            trigger_file = target_location + "/done.OK"
            fs.delete(path(trigger_file))


def delete_base_files(properties):
    for each_table in properties:
        base_location = properties.get(each_table).get("base_location")
        break
    run_cmd("rm %s/*" % base_location)


def move_target_files(dictionary, fs, path, spark):
    args = argument_parser()
    domain_value = args.domain.lower()
    if domain_value == "bef":
        for each_table in dictionary:
            properties = dictionary.get(each_table)
            if properties.get("enable") is True:  # Check if enable is True
                target_location = properties.get("target_location")
                file_prefix = properties.get("file_prefix")
                file_format = properties.get("file_format")
                stage = properties.get("stage", None)
                last_processed = target_location + "/last_processed"
                base_location = properties.get("base_location")
                if not fs.exists(path(last_processed)):
                    fs.mkdirs(path(last_processed))
                list_status = fs.listStatus(path(last_processed))
                filenames = [
                    filename.getPath().getName()
                    for filename in list_status
                    if filename.getPath().getName().startswith(file_prefix)
                ]
                print("filenames are %s" % filenames)
                files = []
                if stage is not None:
                    file_prefix = file_prefix + stage + "_"

                for each_file in os.listdir(base_location):
                    if each_file.startswith(file_prefix) and each_file.endswith(file_format):
                        files.append(each_file)
                print("files are %s" % files)
                today_files = sorted(
                    [
                        each
                        for each in files
                        if each.startswith(file_prefix) and each > max(filenames)
                    ],
                    reverse=False,
                )
                print("today_files are %s" % today_files)
                tgt_file = max(today_files)
                print("tgt_file is %s" % tgt_file)
                dfs = []
                for each in today_files:
                    df = (
                        spark.read.format("csv")
                        .options(header="true")
                        .options(delimiter="|")
                        .option("encoding", "UTF-8")
                        .load(os.path.join("file:///" + base_location, each))
                    )
                    dfs.append(df)
                src_df = reduce(DataFrame.unionAll, dfs)
                tgt_df = (
                    spark.read.format("csv")
                    .options(header="true")
                    .options(delimiter=",")
                    .option("encoding", "UTF-8")
                    .load(os.path.join(target_location, tgt_file))
                )
                # print("tgt_df count is %s" % tgt_df.count())
                # print("src_df count is %s" % src_df.count())
                if src_df.count() == tgt_df.count():
                    fs.delete(path(target_location + "/" + tgt_file))
                    for each in today_files:
                        fs.copyFromLocalFile(
                            path("file://%s/%s" % (base_location, each)),
                            path(last_processed),
                        )
    elif domain_value == "sap":
        for each_table in dictionary:
            properties = dictionary.get(each_table)
            base_location = properties.get("base_location")
            target_location = properties.get("target_location")
            file_format = properties.get("file_format")
            break
        last_processed = target_location + "/last_processed"
        if not fs.exists(path(last_processed)):
            fs.mkdirs(path(last_processed))
        run_cmd("hdfs dfs -rm %s/*%s" % (last_processed, file_format))
        for each_file in os.listdir(base_location):
            if each_file.endswith(file_format):
                run_cmd(
                    "hdfs dfs -put  %s/%s %s"
                    % (base_location, each_file, last_processed)
                )


def main():
    args = argument_parser()
    print(sys.argv)
    spark = (
        SparkSession.builder.master("yarn")
        .appName("ingestion")
        .enableHiveSupport()
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("INFO")
    sc = spark.sparkContext
    hc = spark
    env = args.env.upper()
    if args.storage_conf:
        storage_env_prop = {}
        with open(args.storage_conf, "r") as con:
            try:
                storage_env_prop = yaml.safe_load(con)
            except yaml.YAMLError as exc:
                sys.exit("Error: loading YAML failed" + args.storage_conf)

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
            sys.exit("Error: Root key of storage property is incorrect: " + str(e))

    fs = storage.hadoopfs
    path = storage.hadoopjvm.fs.Path

    with open(args.ingestion_dict_file, "r") as file:
        columns_obj = yaml.safe_load(file)
        if storage.storage_name:
            columns_obj = storage.append_storage_driver(
                columns_obj,
                find=storage_env_prop.get(cloud_storage).get("path_pattern"),
                file_type="yaml",
                url_type=storage.driver_url_datahub,
            )

    columns_obj = columns_obj[args.env.upper()]
    if "--create_trigger" in sys.argv:
        create_trigger(columns_obj[args.domain], fs, path)
    if "--check_trigger" in sys.argv:
        check_trigger(fs, path, columns_obj[args.domain], args.hour)
    if "--delete_trigger" in sys.argv:
        delete_trigger(columns_obj[args.domain], fs, path)
    if "--delete_base_files" in sys.argv:
        delete_base_files(columns_obj[args.domain])
    if "--move_target_files" in sys.argv:
        move_target_files(columns_obj[args.domain], fs, path, spark)
    if "--ingest_files" in sys.argv:
        ingest_files(
            columns_obj[args.domain],
            fs,
            path,
            args.input_date,
            args.hour,
            args.multi_file,
            spark,
        )
    spark.stop()


if __name__ == "__main__":
    main()
