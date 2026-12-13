#####################################################
# File Name: aif_stage_db.py
# Type: Pyspark
# Purpose: To ingest data from stage layer to RDBMS - full/incremental
#        
# Created: 2025-04-29
# Last Updated: 2025-05-21
# Author: IDP Team
#####################################################
import re

from src.utils.aif_utils import (
    get_rdbms_table_count,
    spark_to_rdbms_full_load,
    spark_to_rdbms_incremental_load,
)
from src.utils.df_utils import (
    Result,
    duplicates_count,
    log_error,
    log_info,
    log_warn,
    null_count,
)


def stage_db(input_feed, hc, sc, properties, env, aif_meta, json_obj, col_list=''):
    """
        Method: db_stage
        Arguments: Command line arguments
                :param env : "dev" "QA" "uat" "prod"
                :param input feed: the nth row of input feed list
                :param properties: project specific configuration files from conf/wc_connection.yaml
                :param hc: hive context
                :param sc: spark context
                :param aif_meta: Audit details that needs to be logged
                :param col_list: File ingestion attributes and data type details
    """
    return_code = 1
    if input_feed['load_type'] == 'full':
        return_code = stage_db_full(input_feed, hc, sc, properties, env, aif_meta, json_obj, col_list)
    elif input_feed['load_type'] == 'incremental':
        return_code = stage_db_incremental(input_feed, hc, sc, properties, env, aif_meta, json_obj, col_list)
    return return_code


def stage_db_full(input_feed, hc, sc, properties, env, aif_meta, json_obj, col_list):
    """
        Method: stage_db_full
        Purpose: To ingest entire data from source table
        Arguments: Command line arguments
                :param env : "dev" "QA" "uat" "prod"
                :param input feed: the nth row of input feed list
                :param properties: project specific configuration files from conf/wc_connection.yaml
                :param hc: hive context
                :param sc: spark context
                :param aif_meta: Audit details that needs to be logged
                :param json_obj: json obj contains RDBMS Table metadata like col names, dataypes, primarykey, not null coluns, index
                :param col_list: File ingestion attributes and data type details
    """
    return_code = 1
    condition = '1=1' if input_feed['where_condition'] is None or input_feed['where_condition'] == '' else input_feed['where_condition']

    if input_feed['ingestion_type'] == 'table-based' and input_feed['destination_type'] == 'db2-table':
        if input_feed['source_db'] != '':
            try:
                log_info(f"Process Table : {input_feed['source_db']}.{input_feed['source_table']}")

                cols_list = [(re.sub(r'\s+', ' ', coll)).strip().lower().split(" ")[0] for coll in json_obj['columns_list'] ]
                select_cols = ', '.join(cols_list)

                df = hc.sql(f"""select {select_cols} from {input_feed['source_db']}.{input_feed['source_table']} where {condition}""")
                aif_meta.source_count = df.count()
                ret_import = Result()
                ret_import.exit_code = 0
                
                # Checking duplicates and null records in hive dataframe
                dup_cnt = duplicates_count(input_feed, df, json_obj)
                null_cnt = null_count(input_feed, df, json_obj)
                
                if dup_cnt > 0:
                    log_error(f"{input_feed['source_db']}.{input_feed['source_table']} table is having duplicates. COUNT is : {str(dup_cnt)}")
                elif null_cnt > 0:
                    log_error(f"{input_feed['source_db']}.{input_feed['source_table']} table is having nulls. COUNT is : {str(null_cnt)}")
                else:
                    #df = df.drop("load_dt")
                    rdbms_load_status = spark_to_rdbms_full_load(input_feed, properties[env], hc, sc, df, json_obj)
                    if rdbms_load_status == True:
                        rdbms_count = get_rdbms_table_count(input_feed, properties[env], hc, sc, max_value=None)
                        return_code = 0
                        aif_meta.target_count = rdbms_count
                        aif_meta.status = 'db Success'
                    else:
                        log_error(f"RDBMS Load Status : {str(rdbms_load_status)}")
                        return_code = 1
                        aif_meta.status = 'db Fail'
            except Exception as e:
                log_error(e)
                return_code = 1
                aif_meta.status = 'db Fail'
        else:
            return_code = 0
            aif_meta.status = 'Skipped db'
            log_warn('Skipping db layer')
    return return_code


def stage_db_incremental(input_feed, hc, sc, properties, env, aif_meta, json_obj, col_list):
    """
        Method: stage_db_incremental
        Purpose: To ingest latest records only
        Arguments: Command line arguments
                :param env : "dev" "QA" "uat" "prod"
                :param input feed: the nth row of input feed list
                :param properties: project specific configuration files from conf/wc_connection.yaml
                :param hc: hive context
                :param sc: spark context
                :param aif_meta: Audit details that needs to be logged
                :param json_obj: json obj contains RDBMS Table metadata like col names, dataypes, primarykey, not null coluns, index
                :param col_list: File ingestion attributes and data type details
    """
    return_code = 1
    condition = '1=1' if input_feed['where_condition'] is None or input_feed['where_condition'] == '' else input_feed['where_condition']
    if input_feed['ingestion_type'] == 'table-based' and input_feed['destination_type'] == 'db2-table':
        if input_feed['source_db'] != '':
            try:
                log_info(f"Process Table : {input_feed['source_db']}.{input_feed['source_table']}")

                cols_list = [(re.sub(r'\s+', ' ', coll)).strip().lower().split(" ")[0] for coll in json_obj['columns_list'] ]
                select_cols = ', '.join(cols_list)

                df = hc.sql(f"""select {select_cols} from {input_feed['source_db']}.{input_feed['source_table']} where {condition}""")
                aif_meta.source_count = df.count()
                ret_import = Result()
                ret_import.exit_code = 0
                
                # Checking duplicates and null records in hive dataframe
                dup_cnt = duplicates_count(input_feed, df, json_obj)
                null_cnt = null_count(input_feed, df, json_obj)
                
                if dup_cnt > 0:
                    log_error(f"{input_feed['source_db']}.{input_feed['source_table']} table is having duplicates. COUNT is : {str(dup_cnt)}")
                elif null_cnt > 0:
                    log_error(f"{input_feed['source_db']}.{input_feed['source_table']} table is having nulls. COUNT is : {str(null_cnt)}")
                else:
                    #df = df.drop("load_dt")
                    rdbms_load_status = spark_to_rdbms_incremental_load(input_feed, properties[env], hc, sc, df, json_obj)
                    if rdbms_load_status == True:
                        rdbms_count = get_rdbms_table_count(input_feed, properties[env], hc, sc, max_value=None)
                        return_code = 0
                        aif_meta.target_count = rdbms_count
                        aif_meta.status = 'db Success'
                    else:
                        log_error(f"RDBMS Load Status : {str(rdbms_load_status)}")
                        return_code = 1
                        aif_meta.status = 'db Fail'
                    
            except Exception as e:
                log_error(e)
                return_code = 1
                aif_meta.status = 'db Fail'
        else:
            return_code = 0
            aif_meta.status = 'Skipped db'
            log_warn('Skipping db layer')
    return return_code