from src.utils.aif_utils import get_spark_df_full_load, get_spark_df_incremental_load, \
    get_rdbms_tbl_schema, get_rdbms_tbl_count, get_rdbms_tbl_columns, handle_rdbms_tbl_col_with_specialchar
from src.utils.df_utils import Result, date_time_now
import pyspark.sql.functions as F
from src.utils.df_utils import run_cmd, log_error, log_info, log_warn, get_table_location, drop_table
import traceback

#####################################################
# File Name: aif_db_stage.py
# Type: Pyspark
# Purpose: To ingest data from rdbMS to stage layer - full/incremental
#        Also, to ingest files from HDFS landing location to stage layer
# Created: 06/07/2018
# Last Updated: 25/10/2019
# Author: Infosys
#####################################################

# Incremental start value when the lake table is empty; must be a valid timestamp (a bare '00:00:00' fails on DB2, SQLCODE=-180).
EMPTY_LAKE_MAX_VALUE = '1900-01-01 00:00:00'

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
        return_code = db_stage_full(input_feed, hc, sc, properties, env, aif_meta, col_list)
    elif input_feed['load_type'] == 'incremental':
        return_code = db_stage_incremental(input_feed, hc, sc, properties, env, aif_meta, col_list)
    return return_code


def generate_sql_masking_query(masking_columns, normal_columns, hashing_column, date_column, jumble_column, target_tbl):
    sql_query = list()
    sql_query.append("SELECT ")

    """Replace the first two chars into 'XX'"""
    list(map(lambda x: sql_query.append("mask_first(trim(" + str(x) + "),2) as " + str(x) + ","), masking_columns))
    """Hash the column value"""
    list(map(lambda x: sql_query.append("mask_hash(trim(" + str(x) + ")) as " + str(x) + ","), hashing_column))
    """Trim all the fields to remove the extra paded spaces"""
    list(map(lambda x: sql_query.append("trim(" + str(x) + ") as " + str(x) + ","), normal_columns))
    """Convert the source date field to 'yyyy-MM-dd' format, replace the day and month as '01-01' and convert again to ource format"""
    list(map(lambda x: (lambda a=str(x).split("|")[
        0].lower().strip(), b=str(x).split("|")[
        1].strip(): sql_query.append(
        "nvl(from_unixtime(unix_timestamp(concat(year(from_unixtime(unix_timestamp(nvl(" + a + ",'') , '" + b + "'),'yyyy-MM-dd')),'-01-01'),'yyyy-MM-dd'),'" + b + "'),'') as " + a + ","))(),
        date_column))
    """Check if the length is greater than or equal to 5.if yes, find the hash value of last five chars and repace it with the last five chars of the hash value, else hash the value and replace it with last five chars of the hash value. Handling null and '' values as well."""
    list(map(lambda x: sql_query.append(
        "if(length(trim(" + str(x) + ")) >= 5,concat_ws('',substr(nvl(trim(" + str(x) + "),''),0,instr(nvl(trim(" + str(
            x) + "),''),substr(trim(" + str(
            x) + "),-5))-1),substr(custom_hash(substr(trim(" + str(x) + "),-5)),-5)),if(length(trim(" + str(
            x) + ")) > 0,custom_hash(trim(" + str(x) + ")),''))" + " as " + x + ","), jumble_column))

    sql_query = ''.join(sql_query)[:-1] + " FROM " + target_tbl
    return sql_query


def generate_sql_query(normal_columns, target_tbl):
    sql_query = list()
    sql_query.append("SELECT ")

    """Trim all the fields to remove the extra paded spaces"""
    list(map(lambda x: sql_query.append("trim(" + str(x) + ") as " + str(x) + ","), normal_columns))
    sql_query = ''.join(sql_query)[:-1] + " FROM " + target_tbl
    return sql_query


def generate_sql_masking_df(input_feed, env, hc, sc, df):
    # Column list modification to handle columns with names with special characters for select table query
    if input_feed.get('is_col_has_special_char', 'N') != 'N':
        # Drop the column "row_num" as it's not needed in the select table query
        columns = df.drop("row_num").columns
    else:
        columns = get_rdbms_tbl_columns(input_feed, env, hc, sc)
    columns = list(map(lambda x: x.lower(), columns))
    if input_feed.get('mask_columns'):
        masking_column = list(map(lambda x: x.lower().strip(),
                             list(filter(lambda x: x.startswith('M:'), input_feed['mask_columns'].split("~")))[0][2:].split(
                                 ","))) if len(
            list(filter(lambda x: x.startswith('M:'), input_feed['mask_columns'].split("~")))) > 0 else list()

        hashing_column = list(map(lambda x: x.lower().strip(),
                             list(filter(lambda x: x.startswith('H:'), input_feed['mask_columns'].split("~")))[0][2:].split(
                                 ","))) if len(
            list(filter(lambda x: x.startswith('H:'), input_feed['mask_columns'].split("~")))) > 0 else list()

        date_column = list(map(lambda x: x.strip(),
                          list(filter(lambda x: x.startswith('D:'), input_feed['mask_columns'].split("~")))[0][2:].split(
                              ","))) if len(
            list(filter(lambda x: x.startswith('D:'), input_feed['mask_columns'].split("~")))) > 0 else list()

        date_attr = list(map(lambda x: x.split("|")[0].lower().strip(), date_column))

        jumble_column = list(map(lambda x: x.lower().strip(),
                            list(filter(lambda x: x.startswith('J:'), input_feed['mask_columns'].split("~")))[0][2:].split(
                                ","))) if len(
            list(filter(lambda x: x.startswith('J:'), input_feed['mask_columns'].split("~")))) > 0 else list()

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

                """Schema modification to handle columns with names with special characters for create table query"""
                is_schema_list_string_flag = 1
                if input_feed.get('is_col_has_special_char', 'N') == 'Y':
                    schema = handle_rdbms_tbl_col_with_specialchar(input_feed, properties[env], hc, sc,
                                                                   is_schema_list_string_flag)
                else:
                    schema = get_rdbms_tbl_schema(input_feed, properties[env], hc, sc)

                """adding load_dt"""
                schema = schema + ",load_dt STRING"
                log_info('**************************************************************************')
                log_info('Source table schema for hive table')
                log_info(schema)
                log_info('**************************************************************************')
                stg_tbl_loc = get_table_location(input_feed['target_db'], input_feed['target_table'], properties[env])
                hc.sql('''create table {db}.{tbl}({schema}) stored as parquet location '{loc}' '''
                       .format(db=input_feed['target_db'], tbl=input_feed['target_table'], schema=schema,
                               loc=stg_tbl_loc))
                df = get_spark_df_full_load(input_feed, properties[env], hc, sc, schema)
                aif_meta.source_count = df.count()
                ret_import = Result()
                ret_import.exit_code = 0
                """Masking Code Starts"""
                if input_feed.get('mask_columns', 0) != 0:
                    df = generate_sql_masking_df(input_feed, properties[env], hc, sc, df)
                """Masking Code ends"""
                # date_format pins the fraction to 3 digits; the implicit TIMESTAMP -> STRING cast gave 3 on 2.4 and 6 on 3.5.
                df = df.withColumn("load_dt", F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss.SSS"))
                df = df.drop("row_num")
                df.createOrReplaceTempView("df")
                hc.sql('''insert overwrite table {db}.{tbl} select * from df'''.format(db=input_feed['target_db'],
                                                                                       tbl=input_feed['target_table']))
                hc.sql('refresh table {db}.{tbl}'.format(db=input_feed['target_db'], tbl=input_feed['target_table']))
                hive_count = hc.read.table(
                    '{db}.{tbl}'.format(db=input_feed['target_db'], tbl=input_feed['target_table'])).count()
                ret_size = run_cmd('hadoop fs -du -h -s {loc}'.format(loc=stg_tbl_loc))
                bytes_written = ret_size.stdout.split("  ")[0]
                return_code = 0
                aif_meta.target_count = hive_count
                aif_meta.data_size_mb = bytes_written
                aif_meta.status = 'Stage Success'
            except Exception as e:
                traceback.print_exc()
                log_error(e)
                return_code = 1
                aif_meta.status = 'Stage Fail'
        else:
            return_code = 0
            aif_meta.status = 'Skipped Stage'
            log_warn('Skipping stage layer')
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
                max_column_old = input_feed['lake_max_column']
                partition_delimter = input_feed.get('partition_delimter', ',')
                temp_value = input_feed['lake_max_column'].split(partition_delimter)
                if len(temp_value) > 1:
                    input_feed['lake_max_column'] = "from_unixtime(unix_timestamp(concat_ws(' '," + temp_value[
                        0].strip() + ",if(length(" + temp_value[1].strip() + ") == 6, " + temp_value[
                                                        1].strip() + ", concat('0'," + temp_value[
                                                        1].strip() + "))),'yyyyDDD HHmmss'),'yyyy-MM-dd HH:mm:ss')"
                max_val = hc.sql(
                    "select max({lak_max}) from {lak_db}.{table}".format(lak_max=input_feed['lake_max_column'],
                                                                         lak_db=input_feed['lake_db'],
                                                                         table=input_feed['target_table'])).collect()[
                    0][0]
                input_feed['lake_max_column'] = max_column_old
                log_info(max_val)
                if str(max_val) == 'None':
                    max_val = EMPTY_LAKE_MAX_VALUE
                    log_info(max_val)
                log_info("Max_lake_val %s " % max_val)
                # count number of records to be loaded
                rdbms_count = get_rdbms_tbl_count(input_feed, properties[env], hc, sc, max_val)
                if rdbms_count == 0:
                    aif_meta.status = 'No Increment Records'
                    aif_meta.source_count = rdbms_count
                    return_code = 0
                elif rdbms_count != 0:
                    stg_tbl_loc = get_table_location(input_feed['target_db'], input_feed['target_table'],
                                                     properties[env])
                    hc.sql('''create table {db}.{tbl}({schema}) stored as parquet location '{loc}' '''.format(
                        db=input_feed['target_db'], tbl=input_feed['target_table'], schema=schema, loc=stg_tbl_loc))
                    # import table
                    df = get_spark_df_incremental_load(input_feed, properties[env], max_val, hc, sc, schema)
                    aif_meta.source_count = df.count()
                    ret_import = Result()
                    ret_import.exit_code = 0
                    """Masking Code Starts"""
                    if input_feed.get('mask_columns', 0) != 0:
                        df = generate_sql_masking_df(input_feed, properties[env], hc, sc, df)
                    """Masking Code ends"""
                    """adding load_Dt"""
                    # date_format pins the fraction to 3 digits; the implicit TIMESTAMP -> STRING cast gave 3 on 2.4 and 6 on 3.5.
                    df = df.withColumn("load_dt", F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss.SSS"))
                    df = df.drop("row_num")
                    df.createOrReplaceTempView("df")
                    hc.sql(
                        '''insert overwrite table {db}.{tbl} select * from df'''.format(db=input_feed['target_db'],
                                                                                        tbl=input_feed[
                                                                                            'target_table']))
                    hc.sql(
                        'refresh table {db}.{tbl}'.format(db=input_feed['target_db'], tbl=input_feed['target_table']))
                    hive_count = hc.read.table(
                        '{db}.{tbl}'.format(db=input_feed['target_db'], tbl=input_feed['target_table'])).count()
                    ret_size = run_cmd('hadoop fs -du -h -s {loc}'.format(loc=stg_tbl_loc))
                    bytes_written = ret_size.stdout.split("  ")[0]
                    return_code = 0
                    aif_meta.target_count = hive_count
                    aif_meta.data_size_mb = bytes_written
                    aif_meta.status = 'Stage Success'
                else:
                    return_code = 0
            except Exception as e:
                log_error(e)
                traceback.print_exc()
                aif_meta.status = 'Stage Fail'
        else:
            return_code = 0
            aif_meta.status = 'Skipped stage'
            log_warn('Skipping stage incremental')
    return return_code