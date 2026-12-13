#!/bin/python2
import argparse
import logging
import os
import re
from datetime import datetime
import smtplib
import yaml
import sys
from dateutil.relativedelta import relativedelta
from pyspark.sql import SparkSession
sys.path.append("src.zip")
from src.utils.Storage import *

def create_spark_session(application_name):
    spark = SparkSession \
        .builder \
        .appName(application_name) \
        .master("yarn") \
        .enableHiveSupport() \
        .getOrCreate()
    return spark


DATA_FILE_EXT = "csv"

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s: [%(levelname)s]: %(name)s: %(message)s")


def sla_check_main(spark, conf):
    """Driver process for SLA check of uploaded HDFS files

    Args:
        spark (SparkSession): Spark Session
        conf (dict): Configuration

    Returns:
        _type_: _description_
    """
    is_alert = is_alert_date(conf["alert_schedule"])
    tms_fmt = conf["timestamp_format"]
    target_path = conf["target_path"]
    sla = conf["sla"]
    env = conf["env"]

    logger.info("Is alert date:{}".format(is_alert))

    if is_alert:
        target_files_cache = list_files("HDFS", target_path, spark)

        breached_files = []

        for file in conf["file_list"]:

            logger.info("Starting:{}".format(file))

            try:
                target_files = filter_files(
                    target_files_cache, file, "Y", tms_fmt)

                if not len(target_files):
                    breached_files.append(file)
                    continue

                if is_sla_breached(target_files, sla, tms_fmt):
                    breached_files.append(file)

            except Exception as ex:
                logger.exception(ex)

        if len(breached_files):
            logger.info("Breached files:{}".format(breached_files))
            send_notification(env, breached_files, mail_list)
        else:
            logger.info("SLA hasn't breached")

    return 0


def is_sla_breached(files, sla, time_stamp_fmt):
    time_delta = parse_sla(sla)
    last_upload_date = get_last_load_date(files, time_stamp_fmt)
    if last_upload_date + time_delta < datetime.today():
        return True

    return False


def is_alert_date(alert_schedule):
    frequency = alert_schedule["frequency"].lower()
    period = alert_schedule["period"]

    day_of_week = datetime.today().weekday()
    day_of_month = datetime.today().day

    if frequency not in ["d", "w", "m"]:
        raise Exception("Invalid alert_schedule.frequency provided")

    if frequency == "d":
        return True
    elif frequency == "w" and period == str(day_of_week):
        return True
    elif frequency == "m" and period == str(day_of_month):
        return True

    return False


def parse_sla(sla):
    """Convert Date dict to relativedelta

    Args:
        sla (dict): Dict of date_unit, period

    Returns:
        relativedelta: _description_
    """
    date_unit = sla["date_unit"].lower()
    period = sla["period"]

    date_unit_dict = {"y": "years", "m": "months", "w": "weeks", "d": "days"}

    if date_unit not in date_unit_dict:
        raise Exception("Invalid SLA date unit. Allowed units: d, w, m, y")

    key = date_unit_dict[date_unit]

    return relativedelta(**{key: int(period)})


def send_notification(env, files, mail_list):
    files_str = ", ".join(files)
    subject_template = "COG - SLA Breached in {}".format(env)
    body_template = "SLA has been breached for following files: {} in {}"
    body = body_template.format(files_str, env)
    send_mail(subject_template, body, mail_list)


def send_mail(subject, body, mail_list):
    sender = 'itm@allianz.com.au'
    receivers = mail_list

    message = """From: IT Monitoring <itm@allianz.com.au>
To: {mail_list}
MIME-Version: 1.0
Content-type: text/html
Subject: {subject}

{body}
""".format(mail_list=mail_list, subject=subject, body=body)

    try:
        smtpObj = smtplib.SMTP('localhost')
        smtpObj.sendmail(sender, receivers.split(","), message)
        logger.info("Successfully sent email")
    except smtplib.SMTPException:
        logger.exception("message")


def get_last_load_date(files, time_stamp_fmt):
    """Get the last load date of give table

    Args:
        files (list[str]): File names

    Returns:
        datetime: Last load date
    """
    max_file_name = max(files)
    logger.debug("max_file_name", max_file_name)
    return get_file_timestamp(max_file_name, time_stamp_fmt)


def get_file_timestamp(file_name, time_stamp_fmt):
    """Get timestamp from filename

    Args:
        file_name (str): File name with timestamp
        time_stamp_fmt (str): timestamp format

    Returns:
        datetime: Timestamp of the file
    """
    pattern = convert_timestamp_to_regex(time_stamp_fmt)
    match = re.search(r"_({})".format(pattern), file_name)
    if not match:
        raise Exception("Couldn't parse timestamp")
    load_date = datetime.strptime(match.group(1), time_stamp_fmt)
    return load_date


def filter_files(files, file_name, is_timestamp_suffix, timestamp_format):
    if not files:
        return []

    pattern = "^" + file_name

    if is_timestamp_suffix:
        pattern += convert_timestamp_to_regex(timestamp_format)

    pattern += r".("+DATA_FILE_EXT+")$"

    res = list(filter(lambda file: re.match(pattern, file), files))
    return res


def convert_timestamp_to_regex(timestamp_format):
    result = timestamp_format.replace("%Y", "\d{4}")
    result = result.replace("%m", "\d{2}")
    result = result.replace("%d", "\d{2}")
    return result


def list_files(protocol, path, spark=None):
    """List files in a path for given config_file

    Args:
        protocol (str): Protocol of source
        path (str): Path to search
        spark (SparkSession, optional): Spark Session needed for HDFS list. Defaults to None.

    Raises:
        Exception: _description_

    Returns:
        list[str]: List of csv, trg files
    """
    file_names = []

    if protocol.upper() == "LOCAL":
        file_names = list_local_files(path)
    elif protocol.upper() == "HDFS":
        file_names = list_hdfs_files(spark, path)
    else:
        raise Exception("{}: Unsupported protocol!".format(protocol))

    return file_names


def list_local_files(path):
    """List local files

    Args:
        path (str): Path
        config_file (str): file to search

    Returns:
        list[str]: List of trg and csv files
    """
    return os.listdir(path)


def list_hdfs_files(spark, path):
    """List HDFS files

    Args:
        path (str): Path

    Returns:
        list[str]: List of trg and csv files
    """
    list_of_file_names = None
    try:
        az_storage = AzureStorage.get_storage_instance()
        hadoop = az_storage.hadoopjvm
        fs = hadoop.fs.FileSystem
        conf = az_storage.hadoop_conf

        path = hadoop.fs.Path(path)
        paths = list(map(lambda x: str(x.getPath()), fs.get(conf).listStatus(path)))

        list_of_file_names = [path.split('/')[-1] for path in paths]
    except Exception as ex:
        if 'java.io.FileNotFoundException' in str(ex):
            logger.error("File Not Found")
        else:
            logger.error(ex)
            logger.exception("ERROR retreiving files from HDFS")

    return list_of_file_names


def read_config(conf_file, env, source_type):
    """Read pre processing Config

    Args:
        conf_file (str): Config file path
        env (str): Environment
        source_type (str): Type of load

    Returns:
        Config: config object
    """
    with open(conf_file, 'r') as con:
        conf = yaml.safe_load(con)
        conf = {k.lower(): v for k, v in conf.items()}

        if source_type.lower() not in conf:
            logger.info("conf:{}".format(conf))
            raise Exception(
                "{}: key doesn't exist in config".format(source_type))

        props = conf[source_type.lower()]
        props = {k.lower(): v for k, v in props.items()}
        props["env"] = env

        logger.info("props:{}".format(props))

        props = parse_config_parameters(props, env)

        logger.info("parsed props:{}".format(props))

        validate_config(props)
        return props


def parse_config_parameters(props, env):

    props = {k: parse_param(v, env) for k, v in props.items()}

    return props


def parse_param(val, env):

    if type(val) is dict:
        return {k: parse_param(v, env) for k, v in val.items()}
    elif type(val) is list:
        return [parse_param(v, env) for v in val]

    env = env.lower()
    db_env = env[0]
    val = val.replace("{env}", env)
    val = val.replace("{db_env}", db_env)

    return val


def validate_config(props):
    required_keys = ["target_path", "timestamp_format",
                     "sla", "alert_schedule", "file_list"]
    missing_keys = list(filter(lambda x: x not in props, required_keys))

    if len(missing_keys):
        raise Exception(
            "Missing required keys in the config: {}".format(str(missing_keys)))


def parse_cmd_args():
    cmd_parser = argparse.ArgumentParser(
        description="Cognos file pre processing")
    cmd_parser.add_argument(
        '--env', help='Provide environment [DEV, QA, UAT, PROD]', required=True)
    cmd_parser.add_argument(
        '--conf_file', help='Please provide configuration yaml file [/user/xyz/abc.yml]', required=True)
    cmd_parser.add_argument(
        '--storage_conf', help='Please provide configuration yaml file [/user/xyz/abc.yml]', required=True)
    cmd_parser.add_argument(
        '--processing_type', help='hdfs_upload, sla_check, mqfte_delete', required=True)
    cmd_parser.add_argument(
        '--source_type', help='cog_fin_daily, cog_fin_weekly etc.', required=True)
    cmd_parser.add_argument(
        '--mail_list', help='Mail List', required=True)
    cmd_args = cmd_parser.parse_args()

    return cmd_args


if __name__ == '__main__':
    args = parse_cmd_args()
    spark = create_spark_session("cog_pre_processing")
    processing_type = args.processing_type.upper()

    env = args.env.lower()
    if args.storage_conf:
        storage_env_prop = {}
        with open(args.storage_conf, 'r') as con:
            try:
                storage_env_prop = yaml.safe_load(con)
            except yaml.YAMLError as exc:
                sys.exit("Error: loading YAML failed" + args.storage_conf)

        cloud_storage = next(iter(storage_env_prop))
        storage_prop = storage_env_prop.get(cloud_storage)

        if storage_prop and storage_env_prop.get(cloud_storage).get(env.upper()):
            storage_prop.update(storage_env_prop.get(cloud_storage).get(env.upper()))
        else:
            sys.exit("Error: storage properties configuration is missing required keys")
        storage_prop.update({"sc": spark, "hc": spark})
        storage_function = cloud_storage.capitalize() + "Storage"

        try:
            storage = globals().get(storage_function)(cloud_storage, storage_prop)
        except TypeError as e:
            sys.exit("Error: Root key of storage property is incorrect: "+str(e))

    conf_file = args.conf_file
    source_type = args.source_type.upper()
    mail_list = args.mail_list

    conf = read_config(conf_file, env, source_type)

    if storage.storage_name:
        print("Storage name:", storage.storage_name)
        print("Datahub url:", storage.driver_url_datahub)
        conf = storage.append_storage_driver(conf,
                                                  find=storage_env_prop.get(cloud_storage).get("path_pattern"),
                                                  file_type="yaml", url_type=storage.driver_url_datahub)

    modules = {"SLA_CHECK": sla_check_main}

    if(processing_type.upper() not in modules):
        raise Exception("{}: Unsupported processing type!".format(
            processing_type.upper()))

    res = modules[processing_type.upper()](spark, conf)

    # pre_processing_main(spark, args)
    spark.stop()
