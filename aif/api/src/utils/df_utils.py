#!/bin/python
import json
import logging
import operator
import os
import sys
import time
import traceback
from datetime import *
from re import sub
from subprocess import PIPE, Popen, STDOUT

import pyspark
import pyspark.sql.functions as F
import requests
from dateutil.relativedelta import relativedelta
from pyspark.sql.types import IntegerType, StringType, StructField, StructType
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from src.utils.Storage import AzureStorage


logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


def aif_meta_write(meta_wb,aif_meta, status):
    aif_meta.status = status
    aif_meta.end_time = date_time_now()
    stdin_write_utf8(meta_wb, aif_meta.__str__())
    # meta_wb.stdin.write(aif_meta.__str__().encode())
def convert_columns_to_string(records_intitial_df):
    column_names = [f"`{field.name}`" if '@' in field.name else field.name for field in records_intitial_df.schema]
    casted_columns = []
    for name in column_names:
        casted_col = F.col(name).cast(StringType()).alias(name)
        casted_columns.append(casted_col)
    string_df = records_intitial_df.select(casted_columns)
    # original_schema = string_df.schema.names
    # if "`@odata.id`" in original_schema:
    #     string_df = string_df.withColumnRenamed("`@odata.id`", "@odata.id")
    return string_df

def add_unique_id(df, pk_column, pk_initial):
    """Function Df - Data Frame, pk_column - Primary key column which should have unique id , pk_initial -
        Maximum value for current Primary key column"""
    #res_df = StructType(df.schema.fields + [StructField(pk_column, IntegerType(), False)])
    index_df = df.withColumn("index", F.monotonically_increasing_id())
    index_df = index_df.withColumn(pk_column, (F.col('index') + F.lit(pk_initial)).cast('int')).drop('index')
    return index_df
def find_missing_columns(schema_columns, dataframe_columns,df):
    """
    Identify columns that are present in the schema but missing in the DataFrame.

    :param schema_columns: List of column names in the target schema.
    :param dataframe_columns: List of column names in the DataFrame.
    :return: List of missing column names.
    """
    # Find columns in schema that are not present in the DataFrame
    missing_columns = [col for col in schema_columns if col not in dataframe_columns]
    print('missing_column_df_utils')
    print(missing_columns)
    for col in missing_columns:
        df = df.withColumn(col, F.lit(None))
    return df


def custom_to_iso8601(active_dt, boundary=0, datetime_format="%Y-%m-%d"):
    try:
        dt = datetime.strptime(active_dt, datetime_format)
        dt += timedelta(days=float(boundary))
        if datetime_format == "%Y-%m-%dT%H:%M:%SZ":
            iso_string = dt.replace(tzinfo=timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z')
        else:
            iso_string = dt.strftime(datetime_format)
        return iso_string
    except Exception as e:
        log_error(f"Unable to convert {active_dt} to iso_string {e}")
        return int(active_dt + boundary)

def create_sha_field(df, excluded_columns=None):
    # No caller in api/ (kept because the sibling modules define it). Defined once now (it was duplicated), mutable default removed, and `filter` materialised
    # because Spark 3.1's functions.filter shadowed the builtin under `import *`; the import is now qualified as F.
    if excluded_columns is None:
        excluded_columns = []
    filtered_type = [x for x in df.dtypes if x[0] not in excluded_columns]
    log_info("create_sha_field over %s" % [x[0] for x in filtered_type])
    return df.withColumn("rec_sha", F.sha2(F.concat_ws("||", *(
        df[col_dtypes[0]] if "array" in col_dtypes[1] else col_dtypes[0]
        for col_dtypes in filtered_type)), 256))


def relative_deltadate(end_date, from_date):
    if end_date == None or from_date == None or not end_date or not from_date or end_date == "" or from_date == "" or end_date == "00:00:00.0000000" or from_date == "00:00:00.0000000":
        return ""
    else:
        return relativedelta(datetime.strptime(end_date.split()[0], '%Y-%m-%d'),
                             datetime.strptime(from_date, '%Y-%m-%d')).years


def selective_df(sc, db_table, column_list):
    if type(column_list) == list:
        # print("inside if loop")
        df = sc.read.table(db_table)
        return df.select(*column_list)
    elif type(column_list) == str and column_list.upper() == "ALL":
        # print("inside else(all) loop")
        return sc.read.table(db_table)


def sorter(l):
    res = sorted(l, key=operator.itemgetter(0))
    return [item[1] for item in res]


def str_to_date(str_dt, dt_frmt):
    return datetime.strptime(str_dt, dt_frmt)


def get_year_month(str_dt, in_dt_frmt, out_dt_frmt):
    dt = str_to_date(str_dt, in_dt_frmt)
    if out_dt_frmt == '%Y%m':
        return str(dt.year) + str(dt.month)
    elif out_dt_frmt == '%Y-%m':
        return str(dt.year) + '-' + str(dt.month)


def trim_all_fields(df):
    columns_list = df.columns
    return df.select([F.trim(F.col(i)) for i in columns_list])


def date_time_now():
    return datetime.now().strftime('%Y-%m-%d %H:%M:%S')


def lower_dict(d):
    new_dict = {k.lower(): v for k, v in d.items()}
    return new_dict


def write_to_hdfs(hdfs_file):
    return Popen(["hadoop", "fs", "-put", "-", hdfs_file], stdin=PIPE, bufsize=-1)


def time_stamped(f_name, fmt='%Y-%m-%d-%H%M%S'):
    return f_name + datetime.now().strftime(fmt)


def date_fun(f_name, fmt='{f_name}_%Y-%m-%d'):
    return date.today().strftime(fmt).format(fname=f_name)


def log_error(err):
    print("LOG :" + date_time_now() + ": ERROR : " + str(err))


def log_info(log):
    print("LOG :" + date_time_now() + ": INFO : " + str(log))


def log_warn(log):
    print("LOG :" + date_time_now() + ": WARN : " + str(log))


def log_debug(log):
    print("LOG :" + date_time_now() + ": DEBUG : " + str(log))


class Result:
    pass


def run_cmd(cmd):
    result = Result()
    p = Popen(cmd, shell=True, stdin=PIPE, stdout=PIPE, stderr=STDOUT, close_fds=True, universal_newlines=True,
              bufsize=-1, env=dict(os.environ))
    (stdout, stderr) = p.communicate()
    # drop the Java 17 'NOTE: Picked up JDK_JAVA_OPTIONS' banner so it is not read as command output
    stdout = "".join(l for l in (stdout or "").splitlines(True) if not l.startswith("NOTE: Picked up"))
    result.exit_code = p.returncode
    result.stdout = stdout
    result.stderr = stderr
    result.cmd = cmd
    if p.returncode != 0:
        print("return code " + str(p.returncode))
        print('Error executing command [%s]' % cmd)
        print('stderr: [%s]' % stderr)
        print('stdout: [%s]' % stdout)
    else:
        print("return code " + str(p.returncode))
        print('stderr: [%s]' % stderr)
        print('command [%s]' % cmd)
        print('stdout: [%s]' % stdout)
    return result


def date_minus(end_date, from_date):
    if end_date == None or from_date == None:
        return 0
    else:
        return relativedelta(datetime.strptime(end_date, '%Y-%m-%d'), datetime.strptime(from_date, '%Y-%m-%d')).years


def ageInYears(e, d):
    today = e
    currentYrAnniversary = datetime.date(today.year, d.month, d.day)
    return (today.year - d.year) - (1 if today < currentYrAnniversary else 0)


def delete_hdfs_directory(path, skipTrash=False):
    if skipTrash:
        run_cmd("hadoop fs -rm -R -f -skipTrash " + path)
    else:
        run_cmd("hadoop fs -rm -R -f " + path)


def delete_hdfs_file(path):
    run_cmd('hadoop fs -rm ' + path)


def get_db_location(db, properties_env):
    location = properties_env['db'][db]
    return location


def is_table_exists(db, table, hc):
    hc.catalog.setCurrentDatabase(db)
    tables = map(lambda t: t.name, hc.catalog.listTables())
    if table in tables:
        return True
    else:
        return False


def get_table_location(db, table, properties_env):
    return get_db_location(db, properties_env) + "/" + table


def gen_table_location(db, table, properties_env):
    return get_db_location(db, properties_env) + "/" + table


def drop_table(db, table, hc, properties_env, deleteData=False):
    if deleteData:
        location = get_table_location(db, table, properties_env)
        hc.sql("drop table if exists " + db + "." + table)
        delete_hdfs_directory(location, True)
    else:
        hc.sql("drop table if exists " + db + "." + table)


def stdin_write_utf8(file, input):
    input_string = input.encode(encoding='utf-8')
    file.stdin.write(input_string)
    

def cast_cols(df, cols, data_type):
    for i in [col_name.strip() for col_name in cols]:
        df = df.withColumn(i, F.col(i).cast(data_type))
    return df


def union_missing_columns(df1, df2):
    all_columns = list(set(df1.columns + df2.columns))

    for cols in all_columns:
        if cols not in df1.columns:
            df1 = df1.withColumn(cols, F.lit(None))
        if cols not in df2.columns:
            df2 = df2.withColumn(cols, F.lit(None))

    df1 = df1.select(sorted(all_columns))
    df2 = df2.select(sorted(all_columns))
    result_df = df1.unionByName(df2)
    return result_df


def abfs_write(spark, byte_stream, abfs_path, hadoop_conf):
    try:
        sc = spark.sparkContext
        hadoop_fs = spark._jvm.org.apache.hadoop.fs
        fs = hadoop_fs.FileSystem.get(hadoop_conf)
        IOUtils = sc._jvm.org.apache.hadoop.io.IOUtils
        abfs_path = hadoop_fs.Path(abfs_path)
        out_stream = fs.create(abfs_path)

        chunk_size = 64 * 1024 * 1024
        total_size = len(byte_stream)
        offset = 0

        while offset < total_size:
            # Use explicit comparison instead of min() to avoid shadowing issues
            if offset + chunk_size < total_size:
                end = offset + chunk_size
            else:
                end = total_size
            chunk = byte_stream[offset:end]
            out_stream.write(bytearray(chunk))  # Direct write to ABFS
            offset = end
            if offset % (10 * chunk_size) == 0:  # Log every 640MB
                log_info(f"Progress: {offset}/{total_size} bytes written")

        out_stream.flush()
        out_stream.close()

        return 0
    except Exception as e:
        log_error(traceback.format_exc())
        logger.error(f"Unable to write to the path {e}")
        return 1

def default_columns(df, default_columns):
    for k, v in default_columns.items():
        df = df.withColumn(k, F.lit(v))
        df.show(truncate=False)
    return df


def dict_file_read(props):
    """
    Reads a JSON dictionary from the file path specified in 'CONFIG_DIC_FILE_NAME' key of the props dictionary.

    Parameters:
        props (dict): Dictionary containing configuration, including the key 'CONFIG_DIC_FILE_NAME'.

    Returns:
        dict: Parsed dictionary from the JSON file. Returns an empty dictionary if the file doesn't exist or parsing fails.
    """

    columns_obj = {}
    try:
        dic_file = props.get('CONFIG_DIC_FILE_NAME', None)
        if dic_file:
            log_info("CONFIG_DIC_FILE_NAME {0}".format(dic_file))
            with open(str(dic_file), 'r') as con:
                columns_obj = json.loads(con.read())
    except Exception as e:
        log_error(traceback.format_exc())
        log_error("Error while reading file " + str(props['CONFIG_DIC_FILE_NAME']) + " : " + str(e))
    finally:
        return columns_obj


def schema_definition(columns_obj):
    """
    Creates a Spark StructType schema using a comma-separated string of field names
    provided in the 'sel_fields' key of the input dictionary.

    Parameters:
        columns_obj (dict): Dictionary with a key 'sel_fields', which contains
                            comma-separated column names.

    Returns:
        StructType: A Spark schema with all fields as nullable StringType.
                    Returns None if there's an error.
    """
    try:
        target_columns = columns_obj['sel_fields']
        return StructType([StructField(field.strip(), StringType(), True) for
                           field in target_columns.split(',')])
    except KeyError as ke:
        logging.error(f"Missing expected key in columns_obj: {ke}")
        log_error(traceback.format_exc())
        return None
    except Exception as e:
        logging.error(f"Error while defining schema: {e}")
        log_error(traceback.format_exc())
        return None


def get_nested(data, json_schema):
    """
    Safely retrieves a nested value from a dictionary based on a dot-separated key path.

    Parameters:
        data (dict): The JSON-like dictionary to extract data from.
        json_schema (str): Dot-separated string representing the nested key path (e.g., "user.profile.name").

    Returns:
        Any or None: The nested value if found, otherwise None.
    """
    try:
        keys = json_schema.split('.')
        for key in keys:
            if isinstance(data, dict) and key in data:
                data = data[key]
            else:
                return None
        return data
    except Exception as e:
        # Log or print the error for debugging (optional)
        log_error(f"Error accessing nested key '{json_schema}': {e}")
        log_error(traceback.format_exc())
        return None


def url_req(session, http_method, url=None, payload=None, rate_limit_delay=0):
    """
    Makes an HTTP request using the provided session object.

    Parameters:
        session (requests.Session): A configured session object for making HTTP requests.
        http_method (str): The HTTP method to use (e.g., 'GET', 'POST').
        url (str, optional): The target URL to send the request to. Required.
        payload (dict or str, optional): Data to send with the request (typically for POST, PUT).
        rate_limit_delay (int or float, optional): Delay in seconds before making the request to handle rate limiting.

    Returns:
        requests.Response or None: The response object if the request succeeds, else None.
    """

    log_info(f"Making {http_method} request to URL: {url}")
    if url is None:
        log_error("URL must be provided")
        log_error(traceback.format_exc())
        return None

    rate_limit_delay = int(rate_limit_delay)
    if rate_limit_delay > 0:
        time.sleep(rate_limit_delay)

    try:
        log_info(f"Making {http_method} request to URL: {url}")
        req = session.request(http_method, url=url, data=payload)
        return req

    except (requests.exceptions.HTTPError,
            requests.exceptions.ConnectionError,
            requests.exceptions.Timeout,
            requests.exceptions.RequestException) as err:
        log_error(f"Unable to hit the API: {err}")
        log_error(traceback.format_exc())
        return None
    except ValueError as ve:
        log_error(f"Value error: {ve}")
        time.sleep(10)
        log_error(traceback.format_exc())
        return None

def create_table(spark, input_feed, stg_tbl_loc, df):
    try:
        ddl_schema = df.schema.json()
        schema = spark.sparkContext._jvm.org.apache.spark.sql.types.DataType.fromJson(ddl_schema).toDDL()

        spark.sql('''create table {db}.{tbl}({schema}) stored as parquet location '{loc}' '''.format(
            db=input_feed['target_db'], tbl=input_feed['target_table'], schema=schema,
            loc=stg_tbl_loc))
    except Exception as e:
        log_error(traceback.format_exc())
        log_error(f"Error creating table {input_feed['target_db']}.{input_feed['staging_table']}: {str(e)}")


def table_overwrite(spark, input_feed, abfs_path, df):
    """
    Overwrites a Hive table by creating the table metadata and saving the DataFrame as Parquet files
    to the specified ABFS path.

    :param df: Spark DataFrame to write
    :param abfs_path: Destination path in Azure Blob File System
    """
    try:
        create_table(spark, input_feed, abfs_path, df)
        df.write.mode("overwrite").format("parquet").option('path', abfs_path).save()
    except Exception as e:
        logger.error(f"Failed to overwrite table at {abfs_path}: {e}")
        log_error(traceback.format_exc())
        return 1


def create_session(retries=10, headers=None, ssl_certificate=False, backoff_factor=0.5, status_forcelist=(500, 502, 504)):
    session = requests.Session()
    retry = Retry(
        total=retries,
        read=retries,
        connect=retries,
        backoff_factor=backoff_factor,
        status_forcelist=status_forcelist,
        method_whitelist=frozenset(['GET', 'POST'])
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount('http://', adapter)
    session.mount('https://', adapter)
    if headers:
        session.headers.update(headers)
    session.verify = ssl_certificate
    return session


def save_hive(hc, df, hive_db_name, hive_table_name, abfs_path=None, target="*", mode="append", partition_column="source,active_ym", input_feed=None):
    try:

        # Drop duplicates before writing
        df = df.dropDuplicates()

        # Map of supported write modes
        write_operations = {
            "append": lambda: df.write.mode("append").format("hive").saveAsTable(f"{hive_db_name}.{hive_table_name}"),
            "append_parquet": lambda: df.write.mode("append").format("parquet").option('path', abfs_path).save(),
            "append_partition": lambda: df.select(*target.split(',')).
            write.format("parquet").partitionBy(*partition_column.split(",")).
            mode("append").option('path', abfs_path).save(),
            "overwrite_partition": lambda: df.select(*target.split(',')).write.format("parquet")
            .partitionBy(*partition_column.split(","))
            .mode("overwrite").option('path', abfs_path)
            .saveAsTable(f"{hive_db_name}.{hive_table_name}"),
            "overwrite": lambda: table_overwrite(hc, input_feed, abfs_path, df),
            "skip": lambda: log_info(f"[save_hive] Skipping write as per mode = skip")
        }

        if mode in write_operations:
            log_info(f"[save_hive] Writing with mode: {mode}")
            write_operations[mode]()
        else:
            raise ValueError(f"Invalid mode: {mode}. Supported modes are {list(write_operations.keys())}")

    except Exception as e:
        log_error(traceback.format_exc())
        logger.error(f"[save_hive] Failed to write table {hive_db_name}.{hive_table_name} | Error: {e}")
        df.unpersist()
        hc.catalog.refreshTable(f"{hive_db_name}.{hive_table_name}")
        sys.exit(1)

    finally:
        df.unpersist()
        hc.catalog.refreshTable(f"{hive_db_name}.{hive_table_name}")
