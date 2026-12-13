#####################################################
#File Name: aif_db_stage.py
#Type: Pyspark
#Purpose: To ingest data from rdbMS to stage layer - full/incremental
#        Also, to ingest files from HDFS landing location to stage layer
#Created: 06/07/2018
#Last Updated: 25/10/2019
#Author: IDP Team
#####################################################
import traceback

import pyspark.sql.functions as F

from src.utils.aif_utils import (
    get_rdbms_tbl_columns,
    get_rdbms_tbl_count,
    get_rdbms_tbl_schema,
    get_spark_df_full_load,
    get_spark_df_incremental_load,
)
from src.utils.df_utils import (
    Result,
    cast_projection,
    datetime_pattern_width,
    drop_table,
    get_table_location,
    log_error,
    log_info,
    log_warn,
    normalise_datetime_pattern,
    run_cmd,
)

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
        return_code = db_stage_incremental(input_feed, hc, sc, properties, env, aif_meta,col_list)
    return return_code

def generate_sql_masking_query(masking_columns, normal_columns, hashing_column, date_column, jumble_column, target_tbl):
    sql_query = list()
    sql_query.append("SELECT ")

    """Replace the first two chars into 'XX'"""
    [sql_query.append("mask_first(trim("+str(x)+"),2) as "+str(x)+",") for x in masking_columns]
    """Hash the column value"""
    [sql_query.append("mask_hash(trim("+str(x)+")) as "+str(x)+",") for x in hashing_column]
    """Trim all the fields to remove the extra paded spaces"""
    [sql_query.append("trim("+str(x)+") as "+str(x)+",") for x in normal_columns]
    """Convert the source date field to 'yyyy-MM-dd' format, replace the day and month as '01-01' and convert again to ource format"""
    # Normalise the feed's pattern for java.time and trim the input to the width it can consume (same as the lake DML sites).
    for x in date_column:
        col = str(x).split("|")[0].lower().strip()
        pattern = normalise_datetime_pattern(str(x).split("|")[1].strip())
        width = datetime_pattern_width(pattern)
        sql_query.append(
                "nvl(from_unixtime(unix_timestamp(concat(year(from_unixtime(unix_timestamp(substr(nvl("+col+",''),1,"+str(width)+") , '"+pattern+"'),'yyyy-MM-dd')),'-01-01'),'yyyy-MM-dd'),'"+pattern+"'),'') as "+col+",")
    """Check if the length is greater than or equal to 5.if yes, find the hash value of last five chars and repace it with the last five chars of the hash value, else hash the value and replace it with last five chars of the hash value. Handling null and '' values as well."""
    [sql_query.append(
                "if(length(trim("+str(x)+")) >= 5,concat_ws('',substr(nvl(trim("+str(x)+"),''),0,instr(nvl(trim("+str(x)+"),''),substr(trim("+str(
                    x)+"),-5))-1),substr(custom_hash(substr(trim("+str(x)+"),-5)),-5)),if(length(trim("+str(x)+")) > 0,custom_hash(trim("+str(x)+")),''))" + " as "+x+",") for x in jumble_column]

    sql_query = ''.join(sql_query)[:-1]+" FROM " + target_tbl
    return sql_query


def generate_sql_masking_df(input_feed, env, hc, sc, df):
    if input_feed['ingestion_type'] == 'file-based':
        columns = df.columns
    else:
        columns = get_rdbms_tbl_columns(input_feed, env, hc, sc)
    # Lists are materialised: on Python 3 map/filter return one-shot iterators that this function read more than once.
    columns = list(map(lambda x: x.lower(), columns))

    def _mask_group(prefix, lower):
        """The one mask_columns entry carrying this 'X:' prefix, split on ',' -- [] when absent."""
        tagged = [x for x in input_feed['mask_columns'].split("~") if x.startswith(prefix)]
        if not tagged:
            return list()
        return [x.lower().strip() if lower else x.strip() for x in tagged[0][2:].split(",")]

    masking_column = _mask_group('M:', True)
    hashing_column = _mask_group('H:', True)
    # Not lowered: the pattern half of a D: entry is case-sensitive (`MM` month vs `mm` minute). Only the column half is lowered, by date_attr below.
    date_column = _mask_group('D:', False)

    date_attr = [str(x).split("|")[0].lower().strip() for x in date_column]

    jumble_column = _mask_group('J:', True)

    # Built by filtering `columns` in order, since set iteration order is not stable and made the generated SELECT vary between runs.
    _masked = set(masking_column) | set(hashing_column) | set(date_attr) | set(jumble_column)
    normal_columns = [c for c in columns if c not in _masked]
    sql_query_mask = generate_sql_masking_query(masking_column, normal_columns, hashing_column, date_column, jumble_column,
                                                "mask_tbl")
    print(sql_query_mask)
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
                drop_table(input_feed['target_db'], input_feed['target_table'], hc, properties[env], True)
                if input_feed['select_columns'] != '':
                    # No metadata read on this path, so datetime/time columns cannot be identified; these feeds keep the driver's fraction (see column_kinds in aif_utils.py).
                    log_warn(
                        "select_columns is set for {}.{} -- no metadata read, so no F2/F7/F8 "
                        "fraction rewrite can be applied to any column it selects.".format(
                            input_feed['target_db'], input_feed['target_table']))
                    schema = input_feed['select_columns'].replace(","," string,") + " string"
                    fraction_columns = {}
                else:
                    schema, fraction_columns = get_rdbms_tbl_schema(input_feed, properties[env], hc, sc)
                if input_feed.get('include_loaddate', 0):
                    schema += ",load_dt STRING"
                log_info('**************************************************************************')
                log_info('Source table schema for hive table')
                log_info(schema)
                log_info('**************************************************************************')
                stg_tbl_loc = get_table_location(input_feed['target_db'], input_feed['target_table'], properties[env])
                log_info('Stage table location: {}'.format(stg_tbl_loc))
                create_script = "create table {db}.{tbl}({schema}) stored as parquet location '{loc}' ".format(db=input_feed['target_db'], tbl=input_feed['target_table'], schema=schema,
                               loc=stg_tbl_loc)
                # Logged before it runs, so a failure on catalog state still shows the statement.
                log_info('Create table script:{}'.format(create_script))
                hc.sql(create_script)
                df = get_spark_df_full_load(input_feed, properties[env], hc, sc, schema)
                aif_meta.source_count = df.count()
                ret_import = Result()
                ret_import.exit_code = 0
                """Masking Code Starts"""
                if input_feed.get('mask_columns', 0) or input_feed.get('hash_columns', 0):
                    df=generate_sql_masking_df(input_feed, properties[env], hc, sc, df)
                """Masking Code ends"""
                if input_feed.get('include_loaddate', 0):
                    # date_format pins the fraction to 3 digits; the implicit TIMESTAMP -> STRING cast gave 3 on 2.4 and 6 on 3.5.
                    df = df.withColumn("load_dt", F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss.SSS"))
                df.createOrReplaceTempView("df")
                # Explicit cast per column instead of `select *`; see cast_projection in src/utils/df_utils.py.
                hc.sql('''insert overwrite table {db}.{tbl} select {projection} from df'''.format(
                    db=input_feed['target_db'], tbl=input_feed['target_table'],
                    projection=cast_projection(schema, df.columns, fraction_columns)))
                hc.sql('refresh table {db}.{tbl}'.format(db=input_feed['target_db'], tbl=input_feed['target_table']))
                hive_count = hc.read.table(
                    '{db}.{tbl}'.format(db=input_feed['target_db'], tbl=input_feed['target_table'])).count()
                ret_size = run_cmd(f'hadoop fs -du -h -s {stg_tbl_loc}')
                bytes_written = ret_size.stdout.split("  ")[0]
                aif_meta.target_count = hive_count
                aif_meta.data_size_mb = bytes_written
                return_code = 0
                aif_meta.status = 'Stage Success'
            except Exception as e:  # noqa: BLE001
                log_error(e)
                # Log the statement that raised, since the exception alone does not say which one.
                log_error(traceback.format_exc())
                return_code = 1
                aif_meta.status = 'Stage Fail'
        else:
            return_code = 0
            aif_meta.status = 'Skipped Stage'
            log_warn('Skipping stage layer')
    # End of table ingestion to stage

    return return_code


def db_stage_incremental(input_feed, hc, sc, properties, env, aif_meta,col_list):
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
                schema, fraction_columns = get_rdbms_tbl_schema(input_feed, properties[env], hc, sc)
                # A date-prefixed watermark ('1900-01-01 00:00:00') breaks the SQL Server TIME comparison in get_spark_df_incremental_load; no feed hits this today, so fail loudly.
                max_col_name = str(input_feed.get('lake_max_column', '')).strip('`').lower()
                if max_col_name in fraction_columns and fraction_columns[max_col_name] == "time":
                    log_warn(
                        "lake_max_column {} on {}.{} is classified TIME by the F8 rewrite -- its "
                        "rewritten value is not a valid SQL Server TIME literal, so the next "
                        "incremental read against it will fail rather than silently misload."
                        .format(input_feed['lake_max_column'], input_feed['target_db'],
                                input_feed['target_table']))
                if input_feed.get('include_loaddate', 0):
                    schema += ",load_dt STRING"
                log_info('**************************************************************************')
                log_info('Source table schema for hive table')
                log_info(schema)
                log_info('**************************************************************************')
                max_val = hc.sql(
                    "select max({lak_max}) from {lak_db}.{table}".format(lak_max=input_feed['lake_max_column'],
                                                                         lak_db=input_feed['lake_db'],
                                                                         table=input_feed['target_table'])).collect()[0][0]
                log_info(max_val)
                if str(max_val) == 'None':
                    max_val = EMPTY_LAKE_MAX_VALUE
                    log_info(max_val)
                log_info(f"Max_lake_val {max_val} ")
                # count number of records to be loaded
                rdbms_count = get_rdbms_tbl_count(input_feed, properties[env], hc, sc, max_val)
                if rdbms_count == 0:
                    aif_meta.status = 'No Increment Records'
                    return_code = 0
                    aif_meta.source_count = rdbms_count
                elif rdbms_count != 0:
                    stg_tbl_loc = get_table_location(input_feed['target_db'], input_feed['target_table'],
                                                     properties[env])
                    log_info('Stage table location: {}'.format(stg_tbl_loc))
                    create_script = '''create table {db}.{tbl}({schema}) stored as parquet location '{loc}' '''.format(
                        db=input_feed['target_db'], tbl=input_feed['target_table'], schema=schema, loc=stg_tbl_loc)
                    # Logged before it runs, as in the full-load twin above.
                    log_info('Create table script:{}'.format(create_script))
                    hc.sql(create_script)
                    # import table
                    df = get_spark_df_incremental_load(input_feed, properties[env], max_val, hc, sc, schema)
                    aif_meta.source_count = df.count()
                    ret_import = Result()
                    ret_import.exit_code = 0
                    """Masking Code Starts"""
                    if input_feed.get('mask_columns', 0) or input_feed.get('hash_columns', 0):
                        df = generate_sql_masking_df(input_feed, properties[env], hc, sc, df)
                    """Masking Code ends"""
                    if input_feed.get('include_loaddate', 0):
                        # date_format pins the fraction to 3 digits, as in the full-load twin above.
                        df = df.withColumn("load_dt", F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss.SSS"))
                    df.createOrReplaceTempView("df")
                    # Explicit casts, as in the full-load twin above (F5).
                    hc.sql(
                        '''insert overwrite table {db}.{tbl} select {projection} from df'''.format(
                            db=input_feed['target_db'], tbl=input_feed['target_table'],
                            projection=cast_projection(schema, df.columns, fraction_columns)))
                    hc.sql(
                        'refresh table {db}.{tbl}'.format(db=input_feed['target_db'], tbl=input_feed['target_table']))
                    hive_count = hc.read.table(
                        '{db}.{tbl}'.format(db=input_feed['target_db'], tbl=input_feed['target_table'])).count()
                    ret_size = run_cmd(f'hadoop fs -du -h -s {stg_tbl_loc}')
                    bytes_written = ret_size.stdout.split("  ")[0]
                    aif_meta.target_count = hive_count
                    aif_meta.data_size_mb = bytes_written
                    return_code = 0
                    aif_meta.status = 'Stage Success'
            except Exception as e:
                log_error(e)
                # Log the statement that raised, as in the full-load twin above.
                log_error(traceback.format_exc())
                return_code = 1
                aif_meta.status = 'Stage Fail'
        else:
            return_code = 0
            aif_meta.status = 'Skipped stage'
            log_warn('Skipping stage incremental')
    # End of table ingestion to stage
    elif input_feed['ingestion_type'] == 'file-based':
        pass
    # End of file ingestion to stage
    return return_code
