import os
import sys
import logging
import traceback
from src.utils.df_utils import dict_file_read, log_info, log_error


def get_ingestion_handler(sc, hc, aif_meta, properties, input_feed, args, tbl_exist_ind=None, hadoop_conf=None):
    """
    Provides appropriate ingestion handler based on the data source.

    Args:
        sc: Spark context
        hc: Hive context
        aif_meta: AIF metadata information
        properties: Configuration properties dictionary
        input_feed: Input feed configuration dictionary
        args: Command line arguments
        tbl_exist_ind: Table existence indicator (optional)
        hadoop_conf: Hadoop configuration (optional)

    Returns:
        tuple: Results of stage loading and stage-to-lake operations (stg_load_result, stg_lak_result)
    """
    env = args.env.upper()
    #source = input_feed.get('source', '').lower()
    stg_load_result = 1
    stg_lak_result = 1
    source = properties.get(env, {}).get('project', '').lower()

    log_info(f"Starting ingestion handler for source: {source} in environment: {env}")

    if source == 'verint':
        try:
            from src.aifv2.src_stg import SrcStage as VerintSrcStage
            from src.aifv2.stg_lak import StageLak as VerintStageLak

            properties = properties[env]
            properties['CONFIG_DIC_FILE_NAME'] = args.dict_file
            properties['active_dt'] = args.active_dt

            schema_dic = dict_file_read(properties)

            tables = schema_dic.get("tables", schema_dic)
            column_obj = tables[input_feed['dict_key']]
            log_info(f"Loaded schema for table: {input_feed['dict_key']}")

            log_info("Starting Verint stage load...")
            stg_load_result = VerintSrcStage(hc, properties, column_obj, input_feed, hadoop_conf)()
            log_info(f"Verint stage load result: {stg_load_result}")
            if stg_load_result == 0:
                stg_lak_result = VerintStageLak(hc, properties, column_obj, input_feed, hadoop_conf)()

            return stg_load_result, stg_lak_result
        except ImportError as e:
            log_error(traceback.format_exc())
            log_error(f"Failed to import Verint modules: {e}")
            return stg_load_result, stg_lak_result
        except Exception as e:
            log_error(traceback.format_exc())
            log_error(f"An unexpected error occurred while importing Verint modules: {e}")
            return stg_load_result, stg_lak_result

    elif source in ('cognigy', 'liveagent'):
        try:
            from src.aif.aif_src_stage import stg_load
            from src.aifv2.stg_lak import StageLak as CognigyStageLak
            props_with_env = properties
            properties_without_env = properties[env]
            properties_without_env['CONFIG_DIC_FILE_NAME'] = args.dict_file
            properties_without_env['active_dt'] = args.active_dt
            schema_dic = dict_file_read(properties_without_env)
            
            tables = schema_dic.get("tables", schema_dic)
            
            
            dict_key = input_feed.get('dict_key')   
            if dict_key is None:
                
                log_error(f"dict_key not found! Available keys: {list(input_feed.keys())}")
                # handle error
            
            log_error(f"input_feed['dict_key']: {input_feed['dict_key']}")
            #column_obj = tables[input_feed['dict_key']]
            column_obj = tables.get(dict_key)
            if column_obj is None:
                log_error(f"Schema for table '{dict_key}' not found in dictionary file. Skipping this table.")
            else:
                log_info(f"Loaded schema for table: {dict_key}")


            log_info(f"Starting AIF ingestion for source: {source}")
            stg_load_result = stg_load(sc, hc, aif_meta, props_with_env,input_feed, args, tbl_exist_ind, source)

            log_info(f"AIF stage load result: {stg_load_result}")
            if stg_load_result == 0:
                log_info("Stage load successful. Starting stage-to-lake...")
                stg_lak_result = CognigyStageLak(hc, properties_without_env, column_obj, input_feed, hadoop_conf)()
                log_info(f"AIF stage-to-lake result: {stg_lak_result}")

            return stg_load_result, stg_lak_result
        except ImportError as e:
            log_error(traceback.format_exc())
            log_error(f"Failed to import Cognigy modules: {e}")
            return stg_load_result, stg_lak_result
    else:
        try:

            from src.aif.aif_src_stage import stg_load
            from src.aif.aif_stg_lake import stg_to_lake

            log_info("Starting default ingestion (Salesforce)")
            stg_load_result = stg_load(sc, hc, aif_meta, properties, input_feed, args, tbl_exist_ind, 'salesforce')

            log_info(f"Salesforce stage load result: {stg_load_result}")
            if stg_load_result == 0:

                log_info("Stage load successful. Starting stage-to-lake...")
                stg_lak_result = stg_to_lake(sc, hc, aif_meta, input_feed, properties, args, tbl_exist_ind)

            return stg_load_result, stg_lak_result
        except ImportError as e:
            log_error(traceback.format_exc())
            log_error(f"Failed to import AIF modules: {e}")
            return stg_load_result, stg_lak_result
        except Exception as e:
            log_error(traceback.format_exc())
            log_error(f"An unexpected error occurred while importing AIF modules: {e}")
            return stg_load_result, stg_lak_result

