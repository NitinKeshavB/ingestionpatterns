# !/bin/python
#####################################################
# File Name: aif_stream.py
# Type: Pyspark
# Purpose: To ingest data from source to Hadoop - Allianz Ingestion Framework - (AIF)
# Created: 06/07/2018
# Last Updated: 25/10/2019
# Author: IDP
#####################################################
import sys

sys.path.append("src.zip")
import argparse
import logging
import traceback

import yaml

from src.aif.aif_kafka_lake import bundle_process
from src.run.create_spark_session import create_spark_session
from src.utils.aif_utils import (
    get_credential,
    read_dictionary,
    read_properties,
    read_yaml,
    redact_config,
)
from src.utils.Storage import AzureStorage

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

"""
    Parses command-line arguments for the script.

    Required Arguments:
    --env: Provide environment [DEV, QA, PRD, UAT]
    --conf_file: Please provide connection configuration yaml file [/user/xyz/abc.yml]
    --source_system: Please provide the source system
    Returns:
    argparse.Namespace: An object containing the parsed arguments.
    """
def get_input_args():
    parser = argparse.ArgumentParser()
    requiredNamed = parser.add_argument_group('required named arguments')
    requiredNamed.add_argument('--env', help='Provide environment [DEV, QA, PRD, UAT]', required=True)
    requiredNamed.add_argument('--conf_file',
                               help='Please provide connection configuration yaml file [/user/xyz/abc.yml]',
                               required=True)
    requiredNamed.add_argument('--source_system',
                               help='Please provide the source system',
                               required=True)
    requiredNamed.add_argument('--abfs_path',
                               help='Please provide the abfs path',
                               required=True)
    requiredNamed.add_argument('--storage_conf',
                               help='Please provide storage configuration yaml file [/user/xyz/abc.yml]',
                               required=True)
    requiredNamed.add_argument('--mode',
                               help='Please provide the mode [local, yarn]',
                               required=True)
    try:
        args = parser.parse_args()
        return args
    except SystemExit as e:
        logger.error(f"Error parsing the arguments. Please check the inputs. {e}")
        traceback.print_exc()
        sys.exit(1)

def main():
    args = get_input_args()
    env = args.env.lower()
    env_prefix = env[0:1]
    abfs_path= args.abfs_path.lower()
    source = args.source_system.upper()

    session_conf = create_spark_session(source, "local[4]" if args.mode is None else args.mode)

    spark,sc = session_conf.get_spark()
    #kafka_config = session_conf.get_kafka_conf()

    ###Added storage configuration for IDP2Cloud
    storage_env_prop = {}
    with open(args.storage_conf, 'r') as con:
        try:
            storage_env_prop = yaml.safe_load(con)
        except yaml.YAMLError as exc:
            sys.exit(f"Error: loading YAML failed {args.storage_conf}: {exc}")

    cloud_storage = next(iter(storage_env_prop))
    storage_prop = storage_env_prop.get(cloud_storage)

    if storage_prop and storage_env_prop.get(cloud_storage).get(env.upper()):
        storage_prop.update(storage_env_prop.get(cloud_storage).get(env.upper()))
    else:
        sys.exit("Error: storage properties configuration is missing required keys")
    storage_prop.update({"sc": sc, "hc": spark})

    try:
        storage = AzureStorage(cloud_storage, storage_prop)
    except TypeError as e:
        sys.exit("Error: Root key of storage property is incorrect: "+str(e))

    property_config = read_yaml(args.conf_file)
    property_config = {k: v.format(env=env, env_prefix=env_prefix, abfs_path=abfs_path) for k, v in property_config[source].items()}
    if storage.storage_name:
        logger.info(f"Storage name: {storage.storage_name}")
        logger.info(f"Datahub url: {storage.driver_url_datahub}")
        property_config = storage.append_storage_driver(property_config,
                                                   find=storage_env_prop.get(cloud_storage).get("path_pattern"),
                                                   file_type="yaml", url_type=storage.driver_url_datahub)

    stream_config = dict(read_properties(property_config['stream_properties']))
    logger.info(f"stream_config {stream_config}")
    #Temporary Solution Tech Debt keystore to be used
    api_key = get_credential(property_config, "api_key")
    api_secret = get_credential(property_config, "api_secret")
    stream_config = {k: v.format(env=env, env_prefix=env_prefix,
                                api_key=api_key, api_secret=api_secret) for k, v in stream_config[source].items()}

    logger.info(f"stream_config after interpolation {redact_config(stream_config)}")

    column_config = read_dictionary(property_config['column_schema'])[source]

    active_queries = spark.streams.active
    for query in active_queries:
        logger.error(f"{query.id} and {query.name} with status {query.status} "
                     f"and Recent Progress: {query.recentProgress}")
        query.stop()

    bundle_process(spark, property_config, stream_config, column_config)


if __name__ == "__main__":
    main()
