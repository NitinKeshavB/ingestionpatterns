from src.utils.aif_utils import get_spark_df_full_load, get_spark_df_incremental_load, \
    get_rdbms_tbl_schema, get_rdbms_tbl_count, get_rdbms_tbl_columns
from src.utils.df_utils import Result, date_time_now, itmp_insert_update
from pyspark.sql.functions import lit
from pyspark.sql.functions import *
from pyspark.sql.types import IntegerType, StringType, DoubleType, BooleanType, StructField, StructType, TimestampType , DecimalType , ShortType
from src.utils.df_utils import delete_hdfs_directory
from datetime import datetime
import time, heapq, re
from src.utils.df_utils import run_cmd, log_error, log_info, log_warn, get_table_location, drop_table


#####################################################
# File Name: aif_db_stage.py
# Type: Pyspark
# Purpose: To ingest data from rdbMS to stage layer - full/incremental
#        Also, to ingest files from HDFS landing location to stage layer
# Created: 06/07/2018
# Last Updated: 25/10/2019
# Author: Infosys
#####################################################




def db_stage(input_feed, hc, sc, properties, env, aif_meta, col_list=''):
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
        if input_feed['select_columns'] == '':
            return_code = db_stage_full(input_feed, hc, sc, properties, env, aif_meta, col_list)
        else:
            return_code = db_stage_full_selective(input_feed, hc, properties, env, aif_meta)
    elif input_feed['load_type'] == 'incremental':
        return_code = db_stage_incremental(input_feed, hc, sc, properties, env, aif_meta ,col_list)
    elif input_feed['load_type'] == 'incremental-scd':
        return_code = db_stage_incremental(input_feed, hc, sc, properties, env, aif_meta, col_list)
    return return_code


def generate_sql_masking_query(masking_columns, normal_columns, hashing_column, date_column, jumble_column, target_tbl):
    sql_query = list()
    sql_query.append("SELECT ")

    """Replace the first two chars into 'XX'"""
    for x in masking_columns:
        sql_query.append(f"mask_first(trim({x}),2) as {x},")
    """Hash the column value"""
    for x in hashing_column:
        sql_query.append(f"mask_hash(trim({x})) as {x},")
    """Trim all the fields to remove the extra paded spaces"""
    for x in normal_columns:
        sql_query.append(f"trim({x}) as {x},")
    """Convert the source date field to 'yyyy-MM-dd' format, replace the day and month as '01-01' and convert again to ource format"""
    for x in date_column:
        a = str(x).split("|")[0].lower().strip()
        b = str(x).split("|")[1].strip()
        sql_query.append(
            f"nvl(from_unixtime(unix_timestamp(concat(year(from_unixtime(unix_timestamp(nvl({a},'') , '{b}'),"
            f"'yyyy-MM-dd')),'-01-01'),'yyyy-MM-dd'),'{b}'),'') as {a},")
    """Check if the length is greater than or equal to 5.if yes, find the hash value of last five chars and repace it with the last five chars of the hash value, else hash the value and replace it with last five chars of the hash value. Handling null and '' values as well."""
    for x in jumble_column:
        sql_query.append(
            f"if(length(trim({x})) >= 5,concat_ws('',substr(nvl(trim({x}),''),0,"
            f"instr(nvl(trim({x}),''),substr(trim({x}),-5))-1),"
            f"substr(custom_hash(substr(trim({x}),-5)),-5)),"
            f"if(length(trim({x})) > 0,custom_hash(trim({x})),'')) as {x},")

    sql_query = ''.join(sql_query)[:-1] + " FROM " + target_tbl
    return sql_query


def generate_sql_query(normal_columns, target_tbl):
    sql_query = list()
    sql_query.append("SELECT ")

    """Trim all the fields to remove the extra paded spaces"""
    for x in normal_columns:
        sql_query.append(f"trim({x}) as {x},")
    sql_query = ''.join(sql_query)[:-1] + " FROM " + target_tbl
    return sql_query


def generate_sql_masking_df(input_feed, env, hc, sc, df):
    if input_feed['ingestion_type'] == 'file-based':
        columns = df.columns
    else:
        columns = get_rdbms_tbl_columns(input_feed, env, hc, sc)
    columns = [x.lower() for x in columns]
    if input_feed.get('mask_columns'):
        mask_groups = input_feed['mask_columns'].split("~")

        # A closure, not a module-level helper: this module is star-imported, so new top-level names would leak into other modules.
        def mask_group(prefix):
            """The comma-separated column list for one masking mode, or [] if it is not configured.

            Replaces four copies of `filter(...)[0][2:]` guarded by `len(list(filter(...))) > 0`.
            The 'M:' and 'H:' copies were broken two ways over: `filter` is
            `pyspark.sql.functions.filter` from Spark 3.1 in this star-imported module, so the call
            raised PySparkTypeError; and subscripting a `filter` object has never worked on Python 3
            regardless of Spark. The 'D:' and 'J:' copies wrapped their filter in `list()`, so only
            the Spark 3.1 rebinding broke those. None of it was ever noticed because no shipped
            oracle feed reaches this branch at all -- the 45 rows carrying `mask_columns` are all
            `fs_hv`/`file-based`, and aif_run.py:151 exits before them.
            """
            matched = [group for group in mask_groups if group.startswith(prefix)]
            return matched[0][2:].split(",") if matched else []

        masking_column = [x.lower().strip() for x in mask_group('M:')]

        hashing_column = [x.lower().strip() for x in mask_group('H:')]

        date_column = [x.strip() for x in mask_group('D:')]

        date_attr = [x.split("|")[0].lower().strip() for x in date_column]

        jumble_column = [x.lower().strip() for x in mask_group('J:')]

        normal_columns = list(
            set(columns) - set(masking_column) - set(hashing_column) - set(date_attr) - set(jumble_column))
        sql_query_mask = generate_sql_masking_query(masking_column, normal_columns, hashing_column, date_column,
                                                    jumble_column,
                                                    "mask_tbl")
    else:
        sql_query_mask = generate_sql_query(columns, "mask_tbl")

    log_info(sql_query_mask)
    df.createOrReplaceTempView("mask_tbl")
    df = hc.sql(sql_query_mask).select(*columns)
    hc.catalog.dropTempView("mask_tbl")
    return df


def db_stage_full(input_feed, hc, sc, properties, env, aif_meta, col_list):
    """
        Method: db_stage_full
        Purpose: To ingest entire data from source table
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
    if input_feed['ingestion_type'] == 'table-based' and input_feed['destination_type'] == 'hive-table':
        if input_feed['source_db'] != '':
            try:
                drop_table(input_feed['target_db'], input_feed['target_table'], hc, properties[env], True)
                schema = get_rdbms_tbl_schema(input_feed, properties[env], hc, sc)

                if properties[env].get("is_intra","no").lower() == "yes":
                    input_feed['where_condition_full'] = input_feed.get('where_condition_full') + properties.get('load_threshold') if input_feed.get('where_condition_full') else ""
                    log_info("input_feed['where_condition_full'] : "+input_feed['where_condition_full'])
                    if properties[env]["part"] in str(schema).lower():
                        """adding load_dt"""
                        schema = schema + ",load_dt STRING"
                    else:
                        """adding glb_etl_job_id,dlvry_id,load_dt to full load tables"""
                        schema = schema + ", GLB_ETL_JOB_ID STRING, DLVRY_ID STRING, LOAD_DT STRING"
                else:
                    """adding load_dt"""
                    schema = schema + ",load_dt STRING"

                log_info('**************************************************************************')
                log_info('Source table schema for hive table')
                log_info(schema)
                log_info('**************************************************************************')
                source_count = get_rdbms_tbl_count(input_feed, properties[env], hc, sc)
                aif_meta.source_count = source_count
                stg_tbl_loc = get_table_location(input_feed['target_db'], input_feed['target_table'], properties[env])
                # The space after the quoted location is inside the golden and stays.
                hc.sql(f"create table {input_feed['target_db']}.{input_feed['target_table']}({schema}) "
                       f"stored as parquet location '{stg_tbl_loc}' ")
                df = get_spark_df_full_load(input_feed, properties[env], hc, sc, schema)
                ret_import = Result()
                ret_import.exit_code = 0
                """Masking Code Starts"""
                if input_feed.get('mask_columns', 0) != 0:
                    df = generate_sql_masking_df(input_feed, properties[env], hc, sc, df)
                """Masking Code ends"""
                
                # date_format pins load_dt to 3 fractional digits; the implicit TIMESTAMP -> STRING cast gave 23 characters on 2.4 and 26 on 3.4 (MD-5/F2).
                if properties[env].get("is_intra","no").lower() == "yes":
                    if input_feed['primary_key'] != '':
                        df = df.withColumn("load_dt", date_format(current_timestamp(), "yyyy-MM-dd HH:mm:ss.SSS"))
                    else:
                        df =df.withColumn("glb_etl_job_id", date_format(current_timestamp(), "yyyyMM")) \
                            .withColumn("dlvry_id", date_format(current_timestamp(), "yyyyMM"))   \
                            .withColumn("load_dt", date_format(current_timestamp(), "yyyy-MM-dd HH:mm:ss.SSS"))
                else:
                    df = df.withColumn("load_dt", date_format(current_timestamp(), "yyyy-MM-dd HH:mm:ss.SSS"))

                df.createOrReplaceTempView("df")
                hc.sql(f"insert overwrite table {input_feed['target_db']}.{input_feed['target_table']} "
                       f"select * from df")
                hc.sql(f"refresh table {input_feed['target_db']}.{input_feed['target_table']}")
                hive_count = hc.read.table(
                    f"{input_feed['target_db']}.{input_feed['target_table']}").count()
                ret_size = run_cmd(f"hadoop fs -du -h -s {stg_tbl_loc}")
                bytes_written = ret_size.stdout.split("  ")[0]

                if properties[env].get("is_intra","no").lower() == "yes":
                    print("Check for PK in input feed: ", input_feed['primary_key'])
                    if input_feed['lake_partitions']:
                        """delta glb_etl_job_id, dlvry_id, insert and update count code"""
                        delta_info = itmp_insert_update(input_feed['target_db'], input_feed['target_table'],
                                                        input_feed['load_type'], 'NA', hc)
                        aif_meta.glb_etl_job_id = "NA"
                        aif_meta.delivery_id = "NA"
                        aif_meta.insert_count = delta_info[3]
                        aif_meta.target_count = hive_count
                        aif_meta.data_size_mb = bytes_written
                        aif_meta.status = 'Stage Success'
                    else:
                        ret_size = run_cmd(f"hadoop fs -du -h -s {stg_tbl_loc}")
                        bytes_written = ret_size.stdout.split("  ")[0]
                        aif_meta.target_count = hive_count
                        aif_meta.data_size_mb = bytes_written
                        aif_meta.status = 'Stage Success'
                else:
                    aif_meta.target_count = hive_count
                    aif_meta.data_size_mb = bytes_written
                    aif_meta.status = 'Stage Success'

                return_code = 0
            except Exception as e:
                log_error(e)
                return_code = 1
                aif_meta.status = 'Stage Fail'
        else:
            return_code = 0
            aif_meta.status = 'Skipped Stage'
            log_warn('Skipping stage layer')
    # End of table ingestion to stage


    return return_code


def db_stage_incremental(input_feed, hc, sc, properties, env, aif_meta, col_list):
    """
        Method: db_stage_incremental
        Purpose: To ingest latest records only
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
    log_info("db_stage_incremental")
    if input_feed['ingestion_type'] == 'table-based' and input_feed['destination_type'] == 'hive-table':
        if input_feed['source_db'] != '':
            try:
                drop_table(input_feed['target_db'], input_feed['target_table'], hc, properties[env], True)
                schema = get_rdbms_tbl_schema(input_feed, properties[env], hc, sc)
                schema += ",load_dt STRING"
                log_info('**************************************************************************')
                log_info('Source table schema for hive table')
                log_info(schema)
                log_info('**************************************************************************')
                #max_column_old = input_feed['lake_max_column']
                #temp_value = input_feed['lake_max_column'].split(',')
                #if len(temp_value) > 1:
                #    input_feed['lake_max_column'] = "from_unixtime(unix_timestamp(concat_ws(' '," + temp_value[
                #        0].strip() + ",if(length(" + temp_value[1].strip() + ") == 6, " + temp_value[
                #                                        1].strip() + ", concat('0'," + temp_value[
                #                                        1].strip() + "))),'yyyyDDD HHmmss'),'yyyy-MM-dd HH:mm:ss')"
                if input_feed['load_type'] == 'incremental-scd':
                    #DLVRY_ID's to be used for incremental ingestion will be retrieved and stored in max_val
                    lake_max = input_feed['lake_max_column'] + ' ' + properties.get('load_threshold', '')
                    query = lake_max.format(lak_db=input_feed['lake_db'],
                                            table=input_feed['target_table'])
                    log_info(f"Lake max Query: {query} ")
                    #max_val= get_dlvry_id(input_feed, properties[env], hc, sc, query)
                    df = hc.sql(query)
                    if df.count() == 0:
                        log_warn("No latest DLVRY_ID found for delta extraction. Please check ETL_LD_DLVRY Table")
                        max_val = None
                    else:
                        max_val = ','.join([str(x[0]) for x in df.collect()])
                else:
                    max_val = hc.sql(f"select max({input_feed['lake_max_column']}) "
                                     f"from {input_feed['lake_db']}.{input_feed['target_table']}").collect()[0][0]
                #input_feed['lake_max_column'] = max_column_old
                if str(max_val) == 'None' and input_feed['load_type'] != 'incremental-scd':
                    max_val = '01-JAN-0001 00:00:00'
                log_info(f"Max_lake_val {max_val} ")
                # count number of records to be loaded
                if str(max_val) == 'None':
                    source_count = 0
                else:
                    source_count = get_rdbms_tbl_count(input_feed, properties[env], hc, sc, max_val)
                aif_meta.source_count = source_count
                if source_count == 0:
                    aif_meta.status = 'No Increment Records'
                    return_code = 0
                elif int(aif_meta.source_count) != 0:
                    stg_tbl_loc = get_table_location(input_feed['target_db'], input_feed['target_table'],
                                                     properties[env])
                    hc.sql(f"create table {input_feed['target_db']}.{input_feed['target_table']}({schema}) "
                           f"stored as parquet location '{stg_tbl_loc}'")
                    # import table
                    df = get_spark_df_incremental_load(input_feed, properties[env], max_val, hc, sc, schema)
                    ret_import = Result()
                    ret_import.exit_code = 0
                    """Masking Code Starts"""
                    if input_feed.get('mask_columns', 0) != 0:
                        df = generate_sql_masking_df(input_feed, properties[env], hc, sc, df)
                    """Masking Code ends"""
                    """adding load_Dt"""
                    df = df.withColumn("load_dt", date_format(current_timestamp(), "yyyy-MM-dd HH:mm:ss.SSS"))
                    df.createOrReplaceTempView("df")
                    hc.sql(f"insert overwrite table {input_feed['target_db']}.{input_feed['target_table']} "
                           f"select * from df")
                    hc.sql(f"refresh table {input_feed['target_db']}.{input_feed['target_table']}")
                    hive_count = hc.read.table(
                        f"{input_feed['target_db']}.{input_feed['target_table']}").count()

                    if properties[env].get("is_intra","no").lower() == "yes":
                        """delta glb_etl_job_id, dlvry_id, insert and update count code"""
                        delta_info = itmp_insert_update(input_feed['target_db'],input_feed['target_table'],input_feed['load_type'],max_val,hc)
                        aif_meta.glb_etl_job_id = delta_info[0]
                        aif_meta.delivery_id = delta_info[1]
                        aif_meta.insert_count = delta_info[3]
                        aif_meta.update_count = delta_info[4]

                    ret_size = run_cmd(f"hadoop fs -du -h -s {stg_tbl_loc}")
                    bytes_written = ret_size.stdout.split("  ")[0]
                    return_code = 0
                    aif_meta.target_count = hive_count
                    aif_meta.data_size_mb = bytes_written
                    aif_meta.status = 'Stage Success'
                else:
                    return_code = 0
            except Exception as e:
                log_error(e)
                aif_meta.status = 'Stage Fail'
        else:
            return_code = 0
            aif_meta.status = 'Skipped stage'
            log_warn('Skipping stage incremental')
    # End of table ingestion to stage

    return return_code


def db_stage_full_selective(input_feed, hc, sc, properties, env, aif_meta):
    pass
