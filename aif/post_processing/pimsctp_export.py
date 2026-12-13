#!/bin/python2
import argparse
import logging
import os
import pwd
import shutil
import sys
import tarfile

import yaml

sys.path.append("src.zip")
from datetime import datetime
from zipfile import ZipFile

from pyspark.sql import SparkSession
from src.utils.Storage import *

logger = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s: [%(levelname)s]: %(name)s: %(message)s"
)


def createSparkSession(application_name):
    spark = SparkSession \
        .builder \
        .appName(application_name) \
        .master("yarn") \
        .enableHiveSupport() \
        .getOrCreate()
    return spark


def readConfig(conf_file, env):
    with open(conf_file, 'r') as con:
        try:
            raw = yaml.safe_load(con)
        except yaml.YAMLError:
            logger.exception("ERROR reading YAML config")
            sys.exit(1)

    env_first = env[:1]

    def resolve(val):
        if isinstance(val, str):
            return val.replace("{env}", env).replace("{env_first}", env_first)
        return val

    global_props = {k: resolve(v) for k, v in raw.get('global', {}).items()}
    global_props['env_first'] = env_first

    jobs = {}
    for job_key, job_cfg in raw.get('jobs', {}).items():
        merged = {}
        merged.update(global_props)
        if job_cfg:
            merged.update({k: resolve(v) for k, v in job_cfg.items()})
        jobs[job_key.upper()] = merged

    file_types = {k.upper(): v for k, v in raw.get('file_types', {}).items()}

    return global_props, jobs, file_types


def parseArgs():
    parser = argparse.ArgumentParser(description="regu_rpt post processing")
    parser.add_argument('--env',          help='Environment [dev, qa, uat, prod]',                required=True)
    parser.add_argument('--conf_file',    help='Path to master YAML config file',                  required=True)
    parser.add_argument('--storage_conf', help='Path to storage YAML config file',                 required=True)
    parser.add_argument('--active_dt',    help='Export date [YYYY-MM-DD]',                         required=True)
    parser.add_argument('--job_name',     help='Job e.g. SA_PAYMENTS or MRT_PIMSCTP_SA_PAYMENTS',  required=True)
    return parser.parse_args()


def parseJobKey(job_name, jobs, file_types):
    parts     = job_name.upper().split("_")
    job_key   = None
    state     = None
    file_type = None

    for i in range(len(parts) - 1):
        candidate = parts[i] + "_" + parts[i + 1]
        if candidate in jobs:
            job_key   = candidate
            state     = parts[i]
            file_type = parts[i + 1]
            break

    if not job_key:
        logger.error(f"Cannot match '{job_name}' to any job.")
        logger.error(f"Available jobs: {list(jobs.keys())}")
        sys.exit(1)

    logger.info(f"Job matched           : {job_name} → job_key={job_key} state={state} file_type={file_type}")

    return job_key, state, file_type


def buildProps(job_props, file_type_cfg, state, file_type, active_dt):
    props = dict(job_props)

    props['state']      = state.upper()
    props['file_type']  = file_type.upper()

    props['date_val']   = datetime.strptime(active_dt, '%Y-%m-%d').strftime(props['date_format'])
    props['input_date'] = datetime.strptime(active_dt, '%Y-%m-%d').strftime(props['input_date_format'])

    props['input_file_name'] = (
        state.lower()       + "_" +
        file_type.lower()   + "_" +
        props['input_date'] + ".txt"
    )

    output_code = file_type_cfg.get('output_code', file_type[0]).upper()
    logger.info(f"Output code           : {file_type} → {output_code}")

    props['output_file_name'] = (
        state.upper() +
        "_ALZ"        +
        output_code   +
        props['date_val']
    )

    props['lob']            = 'regu_rpt_' + state.lower()
    props['local_folder']   = os.path.join(props['local_base_folder'], props['lob'])
    props['staging_folder'] = os.path.join(props['local_folder'], props['output_file_name'])
    props['summary_folder'] = os.path.join(props['local_folder'], "summary")

    props['summary_file'] = os.path.join(
        props['summary_folder'],
        props['output_file_name'] +
        props.get('summary_suffix', '_ctrl') +
        "." + props['summary_format']
    )

    props['hdfs_backup_folder'] = os.path.join(
        props['hdfs_base_folder'],
        props['hdfs_bkp_folder']
    )

    props['source_file'] = os.path.join(
        props['input_folder'],
        props['input_file_name']
    )

    if props.get('require_zip', 'N').upper() == 'Y':
        props['output_file'] = os.path.join(
            props['output_folder'],
            props['output_file_name'] + ".zip"
        )
    else:
        props['output_file'] = os.path.join(
            props['output_folder'],
            props['output_file_name'] + "." + props['file_extension']
        )

    return props


def createDirectory(dirName):
    if not os.path.exists(dirName):
        os.makedirs(dirName)
        logger.info("Directory created     : " + dirName)
    else:
        shutil.rmtree(dirName)
        os.makedirs(dirName)
        logger.info("Directory emptied     : " + dirName)


def deleteDirectory(dirName, exit_status="N"):
    if os.path.exists(dirName):
        shutil.rmtree(dirName)
        logger.info("Directory deleted     : " + dirName)
    if exit_status == "Y":
        sys.exit(1)


def createHDFSDirectory(dirName, fs, hadoop):
    if not fs.exists(hadoop.fs.Path(dirName)):
        fs.mkdirs(hadoop.fs.Path(dirName))
        logger.info("HDFS dir created      : " + dirName)


def createSummary(props, output_file):
    try:
        num_lines = sum(1 for line in open(props['source_file']))
        with open(props['summary_file'], 'w') as f:
            if num_lines > 0:
                f.write(props['input_file_name'] + "," + str(num_lines) + "\n")
                logger.info("Summary entry         : " + props['input_file_name'] +
                            " (" + str(num_lines) + " lines)")
            else:
                logger.warning("Source file is empty  : " + props['source_file'])
        logger.info("Summary created       : " + props['summary_file'])
    except Exception as ex:
        logger.error(ex)
        logger.exception("ERROR creating summary")
        deleteDirectory(props['local_folder'], "Y")


def createTar(props):
    tar_path = os.path.join(props['staging_folder'], props['output_file_name'] + ".tar")
    os.chdir(props['staging_folder'])
    with tarfile.open(tar_path, "w") as tar:
        for f in os.listdir('.'):
            if not f.endswith('.tar') and not f.endswith('.zip'):
                tar.add(f)
    logger.info("TAR created           : " + tar_path)
    return tar_path


def createZip(props, files_to_zip):
    zip_path = os.path.join(props['staging_folder'], props['output_file_name'] + ".zip")
    os.chdir(props['staging_folder'])
    with ZipFile(zip_path, "w", allowZip64=True) as zf:
        for f in files_to_zip:
            zf.write(os.path.basename(f))
    logger.info("ZIP created           : " + zip_path)
    return zip_path


def packageFile(props):
    require_zip = props.get('require_zip', 'N').upper()
    require_tar = props.get('require_tar', 'N').upper()
    src_file    = props['source_file']

    if not os.path.exists(src_file):
        logger.error("Source file not found : " + src_file)
        deleteDirectory(props['local_folder'], "Y")

    inner = os.path.join(
        props['staging_folder'],
        props['output_file_name'] + "." + props['file_extension']
    )
    shutil.copy(src_file, inner)
    logger.info("Renamed & staged      : " + inner)

    if require_zip == 'N' and require_tar == 'N':
        logger.info("Packaging             : plain rename only")
        return inner

    if require_zip == 'Y' and require_tar == 'N':
        logger.info("Packaging             : ZIP only")
        return createZip(props, [inner])

    if require_zip == 'Y' and require_tar == 'Y':
        logger.info("Packaging             : TAR + ZIP")
        tar_path = createTar(props)
        return createZip(props, [tar_path])

    if require_zip == 'N' and require_tar == 'Y':
        logger.info("Packaging             : TAR only")
        return createTar(props)


def copyToOutput(props, staged_file, env):
    try:
        output_dir      = props['output_folder']
        files_we_copied = []

        if not os.path.exists(output_dir):
            os.makedirs(output_dir)
            logger.info("Output dir created    : " + output_dir)

        shutil.copy(staged_file, output_dir)
        files_we_copied.append(os.path.basename(staged_file))
        logger.info("Output → folder       : " + os.path.join(
            output_dir, os.path.basename(staged_file)))

        if props.get('create_summary', 'Y').upper() == 'Y' \
                and os.path.exists(props['summary_file']):
            shutil.copy(props['summary_file'], output_dir)
            files_we_copied.append(os.path.basename(props['summary_file']))
            logger.info("Summary → folder      : " + os.path.join(
                output_dir, os.path.basename(props['summary_file'])))

        try:
            sys_id  = pwd.getpwnam('sys_hdp_ctp_' + env).pw_uid
            nifi_id = pwd.getpwnam('nifi').pw_uid
            for fname in files_we_copied:
                fpath = os.path.join(output_dir, fname)
                if os.path.exists(fpath):
                    os.chown(fpath, sys_id, nifi_id)
                    os.chmod(fpath, 0o775)
                    logger.info("Permissions applied   : " + fpath)
        except Exception as e:
            logger.warning("Permission change failed: " + str(e))

    except Exception as ex:
        logger.error(ex)
        logger.exception("ERROR copying to output")
        deleteDirectory(props['local_folder'], "Y")


def backupInHDFS(props, staged_file, sc):
    try:
        az_storage = AzureStorage.get_storage_instance()
        fs     = az_storage.hadoopfs
        hadoop = az_storage.hadoopjvm

        createHDFSDirectory(props['hdfs_backup_folder'], fs, hadoop)

        fs.copyFromLocalFile(False, False,
            hadoop.fs.Path(staged_file),
            hadoop.fs.Path(props['hdfs_backup_folder']))
        logger.info("HDFS backup output    : " + props['hdfs_backup_folder'])

        if props.get('create_summary', 'Y').upper() == 'Y' \
                and os.path.exists(props['summary_file']):
            fs.copyFromLocalFile(False, False,
                hadoop.fs.Path(props['summary_file']),
                hadoop.fs.Path(props['hdfs_backup_folder']))
            logger.info("HDFS backup summary   : " + props['hdfs_backup_folder'])

    except Exception as ex:
        logger.error(ex)
        logger.exception("ERROR backing up to HDFS")


def archiveFiles(props, env):
    archive_folder = os.path.join(
        props.get('archive_base_folder', props['local_base_folder']),
        'archive',
        props['lob'],
        props['output_file_name']
    )

    if not os.path.exists(archive_folder):
        os.makedirs(archive_folder)
        logger.info("Archive folder created : " + archive_folder)

    output_dir  = props['output_folder']
    dt_stamp    = datetime.now().strftime("%Y%m%d%H%M%S")

    summary_in_output = os.path.join(output_dir, os.path.basename(props['summary_file']))
    if os.path.exists(summary_in_output):
        archived_summary = os.path.join(
            archive_folder,
            os.path.basename(props['summary_file']) + "." + dt_stamp
        )
        shutil.move(summary_in_output, archived_summary)
        logger.info("Summary archived       : " + archived_summary)

    if os.path.exists(props['source_file']):
        archived_source = os.path.join(
            archive_folder,
            os.path.basename(props['source_file']) + "." + dt_stamp
        )
        shutil.move(props['source_file'], archived_source)
        logger.info("Source archived        : " + archived_source)

    logger.info("Output folder contents : " + str(os.listdir(output_dir)))
    logger.info("Archive folder contents: " + str(os.listdir(archive_folder)))



def execute(props, sc, env):
    logger.info("=" * 60)
    logger.info("START")
    logger.info("  job           : " + props['state'] + "_" + props['file_type'])
    logger.info("  input file    : " + props['input_file_name'])
    logger.info("  output file   : " + os.path.basename(props['output_file']))
    logger.info("  summary file  : " + os.path.basename(props['summary_file']))
    logger.info("  input_folder  : " + props['input_folder'])
    logger.info("  output_folder : " + props['output_folder'])
    logger.info("  require_zip   : " + props.get('require_zip', 'N'))
    logger.info("  file_extension: " + props['file_extension'])
    logger.info("=" * 60)

    logger.info("STEP 1 : Creating staging directories...")
    createDirectory(props['local_folder'])
    createDirectory(props['staging_folder'])
    createDirectory(props['summary_folder'])

    logger.info("STEP 2 : Packaging file...")
    staged_file = packageFile(props)
    logger.info("STEP 2 : Staged → " + staged_file)

    if props.get('create_summary', 'Y').upper() == 'Y':
        logger.info("STEP 3 : Creating summary file...")
        createSummary(props, staged_file)
    else:
        logger.info("STEP 3 : Skipped (create_summary=N)")

    logger.info("STEP 4 : Copying to output folder...")
    copyToOutput(props, staged_file, env)

    if props.get('hdfs_backup', 'N').upper() == 'Y':
        logger.info("STEP 5 : Backing up to HDFS...")
        backupInHDFS(props, staged_file, sc)
    else:
        logger.info("STEP 5 : Skipped (hdfs_backup=N)")

    logger.info("STEP 6 : Cleaning up staging...")
    deleteDirectory(props['local_folder'])

    logger.info("STEP 7 : Archiving non-final files from output folder...")
    archiveFiles(props, env)

    logger.info("=" * 60)
    logger.info("DONE")
    logger.info("  output  → " + props['output_file'])
    logger.info("  archive → " + os.path.join(
        props.get('archive_base_folder', props['local_base_folder']),
        'archive', props['lob'], props['output_file_name']))
    logger.info("=" * 60)


if __name__ == '__main__':
    args  = parseArgs()
    spark = createSparkSession("regu_rpt_post_processing")
    sc    = spark.sparkContext
    env   = args.env.lower()

    global_props, jobs, file_types = readConfig(args.conf_file, env)

    job_key, state, file_type = parseJobKey(args.job_name, jobs, file_types)

    storage_env_prop = {}
    with open(args.storage_conf, 'r') as con:
        try:
            storage_env_prop = yaml.safe_load(con)
        except yaml.YAMLError:
            sys.exit("Error: loading storage YAML failed: " + args.storage_conf)

    cloud_storage = next(iter(storage_env_prop))
    storage_prop  = storage_env_prop.get(cloud_storage)

    if not storage_prop or not storage_env_prop.get(cloud_storage).get(env.upper()):
        sys.exit("Error: storage config missing required keys for env: " + env.upper())

    storage_prop.update(storage_env_prop.get(cloud_storage).get(env.upper()))
    storage_prop.update({"sc": sc, "hc": spark})
    storage_function = cloud_storage.capitalize() + "Storage"

    try:
        storage = locals().get(storage_function)(cloud_storage, storage_prop)
    except TypeError as e:
        sys.exit("Error: incorrect storage root key: " + str(e))

    if storage.storage_name:
        logger.info("Storage name          : " + storage.storage_name)
        logger.info("Datahub url           : " + storage.driver_url_datahub)

        hdfs_props = {
            'hdfs_base_folder' : global_props['hdfs_base_folder'],
            'hdfs_bkp_folder'  : global_props['hdfs_bkp_folder']
        }
        hdfs_props = storage.append_storage_driver(
            hdfs_props,
            find=storage_env_prop.get(cloud_storage).get("path_pattern"),
            file_type="yaml",
            url_type=storage.driver_url_datahub
        )
        global_props['hdfs_base_folder'] = hdfs_props['hdfs_base_folder']
        global_props['hdfs_bkp_folder']  = hdfs_props['hdfs_bkp_folder']
        logger.info("HDFS base folder      : " + global_props['hdfs_base_folder'])

    file_type_cfg = file_types.get(file_type, {})

    props = buildProps(jobs[job_key], file_type_cfg, state, file_type, args.active_dt)

    logger.info("Resolved source_file  : " + props['source_file'])
    logger.info("Resolved output_file  : " + props['output_file'])
    logger.info("Resolved summary_file : " + props['summary_file'])

    execute(props, sc, env)
    spark.stop()
