#!/bin/python2
import argparse
import codecs
import logging
import os
import re
import shutil
from datetime import datetime
import yaml
import sys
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


logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s: [%(levelname)s]: %(name)s: %(message)s")


def get_last_load_date(fs, path, hdfs_loc, file_prefix, default_date, time_stamp_fmt):
    """Get the last load date (Str) for given fileType

    Args:
        fs : File System Class
        path : File system path Class
        hdfs_loc : Target File Location where processed files are present
        file_prefix : prefix of the file
        time_stamp_fmt : Format of the timestamp in filename

    Returns:
        String: Last load date in str format
    """
    file_names = list_hdfs_files(fs, path, hdfs_loc, file_prefix)
    if file_names:
        max_file_name = max(file_names)
        logger.info("max_file_name :: {}".format(max_file_name))
        date = get_file_date_str(max_file_name, time_stamp_fmt)
    else:  # for the first run, set date to default value
        date = datetime.strptime(default_date, '%Y-%m-%d').strftime(time_stamp_fmt)

    logger.info("Recent Load Date is :: {}".format(date))
    return date


def get_file_date_str(file_name, timestamp_fmt):
    """Get date from filename and return date in string with specified time stamp format

    Args:
        file_name (str): Name of the file
        timestamp_fmt (str): timestamp format

    Returns:
        String: Date of the file as string
    """
    pattern = convert_timestamp_to_regex(timestamp_fmt)
    match = re.search(r"({})".format(pattern), file_name)
    if not match:
        raise Exception("Couldn't parse timestamp")
    load_date_str = match.group()
    return load_date_str


def filter_files(src, recent_load_date, file_prefix, timestamp_fmt, file_format):
    """Get list of latest files based on recent load date

    Args:
        src (str): Source path
        recent_load_date (str): Max File date of all files in target location

    Returns:
        List: List of new file name(s)
    """

    # Get all files with specified file_prefix from src
    file_names = list_local_files(src, file_prefix, file_format)
    if not file_names:
        return []

    # Filter new files
    filtered_files = []
    pattern = convert_timestamp_to_regex(timestamp_fmt)
    for f in file_names:
        date = re.search(r"({})".format(pattern), f).group()
        if date > recent_load_date:
            filtered_files.append(f)

    return filtered_files


def convert_timestamp_to_regex(timestamp_format):
    result = timestamp_format.replace("%Y", "\d{4}")
    result = result.replace("%m", "\d{2}")
    result = result.replace("%d", "\d{2}")
    return result


def list_local_files(src, file_prefix, file_format):
    """List local files

    Args:
        src (str): path
        file_prefix (str): prefix of file to search

    Returns:
        list[str]: List of  all csv file names
    """

    return [f_n for f_n in os.listdir(src) if f_n.startswith(file_prefix) and f_n.endswith(file_format)]


def list_hdfs_files(fs, path, hdfs_loc, file_prefix):
    """List HDFS files

    Args:
        fs : FileSystem Class
        path : Path Class
        hdfs_loc(str) : HDFS path
        file_prefix (str): prefix of file

    Returns:
        list[str]: List of csv files in specified path with specified prefix
    """
    list_of_file_names = None
    try:

        paths = list(map(lambda x: str(x.getPath()), fs.listStatus(path(hdfs_loc))))
        if file_prefix:
            list_of_file_names = [p.split('/')[-1] for p in paths if file_prefix in p]
        else:
            list_of_file_names = [p for p in paths]
    except Exception as ex:
        if 'java.io.FileNotFoundException' in str(ex):
            logger.error("File Not Found")
        else:
            logger.error(ex)
            logger.exception("ERROR retreiving files from HDFS")

    return list_of_file_names


def read_config(conf_file, env):
    """Read pre-processing Config
    Args:
        conf_file (str): Config file path
        env (str): environment
    Returns:
        Config: config object
    """
    props = {}
    with open(conf_file, 'r') as con:
        try:
            props = yaml.safe_load(con)
        except yaml.YAMLError as exc:
            logger.exception("ERROR reading Yaml config")
    props['env_first'] = env[:1]
    props = {k: v.replace("{env}", env).replace("{env_first}", props['env_first']) for k, v in props.items()}
    return props


def copy_to_hdfs(fs, path, file_loc, target):
    """Copy cleaned file to target location in HDFS
    Args:
        fs : File System class
        path: Path class
        file_loc: Full path of file to be copied
        target : target HDFS location
    Returns:
        None
    """

    fs.copyFromLocalFile(path(file_loc), path(target))
    logger.info("Copied {} to target location :: {}".format(file_loc, target))


def copy_src_files(src, last_load_date, file_prefix, temp, timestamp_format, file_format):
    """Copy latest source files to temp location
    Args:
        src : Source location
        last_load_date: Latest file date from target location
        file_prefix: Prefix of the file
        temp : temp location to which files are to be copied
    Returns:
        None
    """

    # Get Latest files from source
    src_files_list = filter_files(src, last_load_date, file_prefix, timestamp_format, file_format)

    # Create temp directory if it doesn't exist
    try:
        os.makedirs(temp)
    except OSError:
        if not os.path.isdir(temp):
            raise

    # Copy files to temp directory
    if len(src_files_list):
        for file in src_files_list:
            file_path = os.path.join(src, file)
            shutil.copy(file_path, temp)
            logger.info("Copied {} to {} directory".format(file, temp))
    else:
        logger.info("There are no new files!")

    return src_files_list


def count_lines(org_file):
    """Count number of lines in given file
    Args:
        org_file : Full path of file
    Returns:
        count of records
    """
    try:
        count = sum(1 for line in open(org_file))
    except Exception as e:
        logger.error("Cannot open file :: {} due to exception - {}".format(org_file, e))
        raise
    return count

def clean_csv_file(file_path, debug=False):
    """Cleans the CSV file by removing BOM characters if present.
    Args:
        file_path (str): Full path of the CSV file to be cleaned."""

    # Read the file content
    with open(file_path, 'rb') as fin:
        raw = fin.read()

    if debug:
        print(f"[DEBUG] {os.path.basename(file_path)} raw start bytes: {raw[:12]!r}")
    removed_info = {
        'removed_utf8_bom_bytes': False,
        'removed_bom_char': False,
        'removed_literal_chars': False,
        'original_decode': None,
    }

    # Strip BOM, bytes if present
    if raw.startswith(b'\xef\xbb\xbf'):
        raw = raw[3:]

        removed_info['removed_utf8_bom_bytes'] = True
        if debug:
            print("[DEBUG] Removed UTF-8 BOM bytes from start of file")

    try:
        text = raw.decode('utf-8')
        removed_info['original_decode'] = 'utf-8'
        if debug:
            print("[DEBUG] Decoded file content as UTF-8 successfully")
    except UnicodeDecodeError:
        text = raw.decode('latin-1')
        removed_info['original_decode'] = 'latin-1'
        if debug:
            print("[DEBUG] Decodeding as UTF-8 failed - decoded as Latin-1 successfully")

    if debug:
        print(f"[DEBUG] text start (repr): {repr(text[:12])}")

    # Remove BOM character if present
    leading_pattern = re.compile(r'^(?:\ufeff|ï»¿|[\x00-\x1F\x7F])+')

    new_text, num_subs = leading_pattern.subn('', text)
    if num_subs > 0:
        # Determine what was removed
        if '\ufeff' in text[:6]:
            removed_info['removed_bom_char'] = True
            if text.startswith('ï»¿'):
                removed_info['removed_literal_chars'] = True
            if debug:
                print(f"[DEBUG] Removed BOM character from start of file")

    lines = new_text.splitlines(keepends=True)
    if lines and lines[0].strip() == '':
        if debug:
            print(f"[DEBUG] Removed leading empty line from file")
        lines = lines[1:]

    final_text = ''.join(lines)
    with open (file_path, 'w', encoding='utf-8') as fout:
        fout.write(final_text)

    if debug:
        print(f"[DEBUG] Wrote cleaned file as UTF-8: {file_path}")
        print(f"[DEBUG] Removed info: {removed_info}")
    return removed_info

def delete_lines(org_file, line_numbers):
    """
    Deletes specified line numbers from org_file
    Args:
        org_file : Full path of file
    Returns:
        None
    """
    logger.info("Processing File :: {}".format(org_file))
    logger.info("File record count with all records:: {}".format(count_lines(org_file)))
    dummy_file = org_file + '.bak'
    counter = 1
    with open(org_file, 'r') as read_obj, open(dummy_file, 'w') as write_obj:
        for line in read_obj:
            if counter not in line_numbers:
                write_obj.write(line)
            counter += 1

    os.remove(org_file)
    os.rename(dummy_file, org_file)

    logger.info("File record count after removing first line:: {}".format(count_lines(org_file)))


def delete_temp_contents(temp_path):
    """Deletes specified path either directory or file
    Args:
        temp_path : path of the directory or file to be deleted
    Returns:
        None
    """
    if os.path.exists(temp_path):
        if os.path.isdir(temp_path):
            shutil.rmtree(temp_path)
            logger.info("Deleted directory :: {}".format(temp_path))
        elif os.path.isfile(temp_path):
            os.remove(temp_path)
            logger.info("Deleted file :: {}".format(temp_path))
    else:
        logger.info("{} doesn't exist!".format(temp_path))


def parse_cmd_args():
    parser = argparse.ArgumentParser()

    requiredNamed = parser.add_argument_group('required named arguments')

    requiredNamed.add_argument('--env', help='Provide environment [DEV, QA, PRD, UAT]', required=True)

    requiredNamed.add_argument('--conf_file', help='configuration yaml file [/user/xyz/abc.yml]', required=True)

    requiredNamed.add_argument('--storage_conf', help='configuration yaml file [/user/xyz/abc.yml]', required=True)

    cmd_args = parser.parse_args()

    return cmd_args


if __name__ == '__main__':

    spark = create_spark_session("webchat_pre_processing")
    args = parse_cmd_args()
    env = args.env.lower()
    conf_file = args.conf_file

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
            sys.exit("Error: Root key of storage property is incorrect: " + str(e))

    az_storage = AzureStorage.get_storage_instance()
    filesystem = az_storage.hadoopjvm.fs.FileSystem
    path = az_storage.hadoopjvm.fs.Path
    spark_config = az_storage.hadoop_conf
    fs = az_storage.hadoopfs

    # Get properties from config
    conf = read_config(conf_file, env)

    if storage.storage_name:
        print("Storage name:", storage.storage_name)
        print("Datahub url:", storage.driver_url_datahub)
        conf = storage.append_storage_driver(conf,
                                             find=storage_env_prop.get(cloud_storage).get("path_pattern"),
                                             file_type="yaml", url_type=storage.driver_url_datahub)

    file_prefixes = conf['file_prefix'].split(',')

    temp = conf['temp_dir']

    source = conf['source_dir']
    target = conf['target_dir']

    timestamp_format = conf['timestamp_format']
    file_format = conf['file_format']
    default_date = conf['default_date']

    # Delete temp directory if exists
    delete_temp_contents(temp)

    for file_prefix in file_prefixes:

        # Get Last Load Date
        logger.info("-------------------- Processing latest files for the filetype :: {} ------------------"
                    .format(file_prefix))
        last_load_date = get_last_load_date(fs, path, target, file_prefix, default_date, timestamp_format)

        # Copy files from Source to temp
        file_names = copy_src_files(source, last_load_date, file_prefix, temp, timestamp_format, file_format)

        # clean and copy files to target - Remove Header from each file
        if len(file_names):
            for f in file_names:
                file = os.path.join(temp, f)
                # Clean CSV file
                clean_csv_file(file, debug=False)
                # Copy file to target dir
                copy_to_hdfs(fs, path, file, target)
                # Delete file from temp dir
                delete_temp_contents(file)

    spark.stop()