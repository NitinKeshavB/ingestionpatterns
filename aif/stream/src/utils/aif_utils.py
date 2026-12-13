#!/bin/python
import configparser
import json
import logging
import traceback

import yaml

from src.utils.Storage import AzureStorage

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

"""
    Reads a properties file and returns a ConfigParser object containing the properties.
    Args:
    property_file (str): The path to the properties file.
    Returns:
    configparser.ConfigParser: A ConfigParser object containing the properties if successful, None otherwise.
"""

def read_properties(property_file):
    config = configparser.ConfigParser()
    try:
        config.read(property_file)
        return config
    except FileNotFoundError:
        logger.error(f"Error: The file '{property_file}' was not found.")
    except configparser.Error as e:
        logger.error(f"Error reading the properties file: {e}")
    except Exception as e:
        logger.error(f"An unexpected error occurred: {e}")
    return None


"""
    Reads a YAML configuration file and returns its contents as a dictionary.
    Args:
    yaml_config (str): The path to the YAML configuration file.
    Returns:
    dict: A dictionary containing the properties from the YAML file if successful, None otherwise.
"""

def read_yaml(yaml_config):
    with open(yaml_config, 'r') as con:
        try:
            properties = yaml.safe_load(con)
            logger.info("Read yaml connection file !")
            logger.info(f"{properties} read yaml configuration file")
            return properties
        except yaml.YAMLError as exc:
            logger.error(exc)
            traceback.print_exc()
        except Exception as e:
            logger.error(f"An unexpected error occurred: {e}")
            traceback.print_exc()
        return None


"""
    Reads a JSON file and returns its contents as a dictionary.
    Args:
    json_file (str): The path to the JSON file.
    Returns:
    dict: A dictionary containing the properties from the JSON file if successful, None otherwise.
"""

def read_dictionary(dict_config):
    try:
        with open(dict_config, 'r') as file:
            dict_conf = json.load(file)
            logger.info("Read JSON file successfully!")
        return dict_conf
    except json.JSONDecodeError as exc:
        logger.error(f"Error reading JSON file: {exc}")
    except FileNotFoundError:
        logger.error(f"Error: The file '{dict_config}' was not found.")
    except Exception as e:
        logger.error(f"An unexpected error occurred: {e}")
    return None


# Substrings that make a key or a value credential-bearing. Both are checked: kafka.sasl.jaas.config has no "password" in its key, only in its value.
_SECRET_KEY_MARKERS = ('password', 'secret', 'jaas', 'token', 'keytab')
_SECRET_VALUE_MARKERS = ('loginmodule', 'password=')
_REDACTED = '***REDACTED***'


def redact_config(config):
    """Return a copy of a config mapping with credential-bearing values replaced by a placeholder.

    Use this instead of logging a config dict directly. It exists because the interpolated Kafka
    options carry the live Confluent api_key and api_secret inside kafka.sasl.jaas.config, and three
    log lines were writing them in cleartext at INFO into YARN container logs -- where they are
    readable by anyone with the application id, survive log aggregation, and outlive the credential
    rotation that would otherwise contain the exposure. Redacting at the log site rather than removing
    the log lines keeps the option NAMES visible, which is what those lines were actually useful for.

    Deliberately over-broad: a key called api_secret holding the harmless ALIAS name 'nrt_api_secret'
    is redacted too. A redactor's false positives cost a debugging round trip and its false negatives
    cost a credential rotation, so the bias is set in that direction on purpose.

    Accepts anything with .items() and is a no-op for anything else, so it is safe to wrap a value that
    turns out not to be a mapping rather than replacing a log line with a TypeError.
    """
    if not hasattr(config, 'items'):
        return config
    redacted = {}
    for key, value in config.items():
        key_text = str(key).lower()
        value_text = str(value).lower()
        if any(marker in key_text for marker in _SECRET_KEY_MARKERS) \
                or any(marker in value_text for marker in _SECRET_VALUE_MARKERS):
            redacted[key] = _REDACTED
        elif hasattr(value, 'items'):
            redacted[key] = redact_config(value)
        else:
            redacted[key] = value
    return redacted


def get_credential(env_prop, alias_val):
    storage = AzureStorage.get_storage_instance()
    hadoop_conf = storage.hadoop_conf
    cred = ""
    #hadoop_conf = sc._jsc.hadoopConfiguration()
    hadoop_conf.set("hadoop.security.credential.provider.path", env_prop['credential_file'])
    alias = hadoop_conf.getPassword(env_prop[alias_val])
    cred = ''.join(list(map(lambda x: x, alias)))
    return cred