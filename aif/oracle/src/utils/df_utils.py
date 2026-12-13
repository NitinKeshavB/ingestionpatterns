#!/bin/python
import operator
import os
from datetime import *
from re import sub
from subprocess import PIPE, STDOUT, Popen

import pyspark.sql.functions as F
from dateutil.relativedelta import relativedelta
from pyspark.sql.types import IntegerType, StructField, StructType

from src.utils.Storage import AzureStorage


def aif_meta_write(meta_wb,aif_meta, status):
    aif_meta.status = status
    aif_meta.end_time = date_time_now()
    meta_wb.stdin.write(str(aif_meta).encode('utf-8'))

def itmp_meta_write(meta_wb,itmp_meta, status):
    itmp_meta.job_status = status
    itmp_meta.job_end_datetime = date_time_now()
    meta_wb.stdin.write(str(itmp_meta).encode('utf-8'))
    
def itmp_write(meta_wb,itmp_meta):
    meta_wb.stdin.write(str(itmp_meta).encode('utf-8'))

def itmp_insert_update(db_name, tbl_name, load_type, max_val, hc):
    glb_etl_job_id_collection, dlvry_id_collection, updated_dlvry_id_collection, insert_count, update_count = '', '', '', '0', '0'

    query = f'''select distinct glb_etl_job_id, dlvry_id from {db_name}.{tbl_name}'''
    log_info(f"delta glb_etl_job_id and dlvry_id query : {query} ")
    df = hc.sql(query)
    if df.count() != 0:
        glb_etl_job_id_collection = '|'.join([str(x[0]) for x in df.select("glb_etl_job_id").distinct().collect()])
        dlvry_id_collection = '|'.join([str(x[0]) for x in df.select("dlvry_id").distinct().collect()])

    if load_type.lower() == 'full':
        query = f'''select count(*) as insert_count from {db_name}.{tbl_name}'''
        log_info(f"delta insert count query : {query} ")
        df = hc.sql(query)
        if df.count() != 0:
            insert_count=df.collect()[0][0]
    else:
        """calculating insert and update count for incremental load"""
        query = f'''select sum(case when cast(dlvry_id as int) in ({max_val}) then 1 else 0 end ) as insert_count,
            sum(case when cast(dlvry_id as int) not in ({max_val}) then 1 else 0 end ) as update_count 
            from {db_name}.{tbl_name}'''
        log_info(f"delta insert and update count query : {query} ")
        df = hc.sql(query)
        if df.count() != 0:
            insert_count=df.collect()[0][0]
            update_count=df.collect()[0][1]

        """calculating list of updated deliveryId"""
        job_ids_for_sql = glb_etl_job_id_collection.replace('|', ',')
        query_dlvry_updates = f'''select cast(dlvry_id as int) as updated_dlvry_id from {db_name}.{tbl_name} 
            where cast(glb_etl_job_id as int) in ({job_ids_for_sql}) and cast(dlvry_id as int) not in ({max_val})'''
        log_info(f"updated dlvry_id's query : {query_dlvry_updates} ")
        df = hc.sql(query_dlvry_updates)
        print("updated delivery_id's: ", df.show())
        if df.count() != 0:
            updated_dlvry_id_collection = '|'.join([str(x[0]) for x in df.select("updated_dlvry_id").distinct().collect()])
        print("list of updated dlvry_id", updated_dlvry_id_collection)
    return glb_etl_job_id_collection, dlvry_id_collection, updated_dlvry_id_collection, insert_count, update_count

def read_hdfs_file_header(sc,file):
    #hadoop = sc._jvm.org.apache.hadoop
    #conf = hadoop.conf.Configuration()
    #fs = hadoop.fs.FileSystem.get(conf)
    storage = AzureStorage.get_storage_instance()
    hadoop = storage.hadoopjvm
    conf = storage.hadoop_conf
    fs = storage.hadoopfs
    path = hadoop.fs.Path(file)
    header = str(fs.open(path).readLine())
    return header

def add_unique_id(df, pk_column, pk_initial):
    """Function Df - Data Frame, pk_column - Primary key column which should have unique id , pk_initial -
        Maximum value for current Primary key column"""
    res_df = StructType(df.schema.fields + [StructField(pk_column, IntegerType(), False)])
    return df.rdd.zipWithIndex() \
        .map(lambda row_and_id: {**row_and_id[0].asDict(),
                                 pk_column: row_and_id[1] + pk_initial}) \
        .toDF(res_df)


def create_sha_field(df, excluded_columns=None):
    excluded_columns = [] if excluded_columns is None else excluded_columns
    filtered_type = [x for x in df.dtypes if x[0] not in excluded_columns]
    print(filtered_type)
    return df.withColumn("rec_sha", F.sha2(F.concat_ws("||", *[
        df[col_dtypes[0]] if "array" in col_dtypes[1] else col_dtypes[0]
        for col_dtypes in filtered_type]), 256))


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
        print(f'Error executing command [{cmd}]')
        print(f'stderr: [{stderr}]')
        print(f'stdout: [{stdout}]')
    else:
        print("return code " + str(p.returncode))
        print(f'stderr: [{stderr}]')
        print(f'command [{cmd}]')
        print(f'stdout: [{stdout}]')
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

def create_hdfs_dir(path):
    run_cmd('hadoop fs -mkdir -p ' + path)

def chk_hdfs_file(path):
    res = run_cmd('hadoop fs -test -e ' + path)
    return res.exit_code

def chk_hdfs_dir(path):
    res = run_cmd('hadoop fs -test -d ' + path)
    return res.exit_code

def get_hdfs_file_count(filename):
    res = run_cmd('hadoop fs -cat ' + filename + " 2>/dev/null | wc -l")
    # ignore JVM banner lines (e.g. "NOTE: Picked up JDK_JAVA_OPTIONS") - the count is the last line
    return res.stdout.strip().splitlines()[-1].strip()

def move_hdfs_file(from_path, to_path):
    res = run_cmd('hadoop fs -mv ' + from_path + " " + to_path)
    return res.exit_code

def get_hdfs_file_size(filename):
    res = run_cmd('hadoop fs -du -h -s ' + filename + " 2>/dev/null")
    # ignore JVM banner lines (e.g. "NOTE: Picked up JDK_JAVA_OPTIONS") - the du output is the last line
    return res.stdout.strip().splitlines()[-1].split("  ")[0]

def get_hdfs_file(input_path, output_path):
    res = run_cmd('hadoop fs -get -f ' + input_path + " " + output_path)
    return res.exit_code

def put_hdfs_file(input_path, output_path):
    res = run_cmd('hadoop fs -put -f ' + input_path + " " + output_path)
    return res.exit_code

def get_db_location(db, properties_env):
    location = properties_env['db'][db]
    return location


def is_table_exists(db, table, hc):
    hc.catalog.setCurrentDatabase(db)
    tables = [t.name for t in hc.catalog.listTables()]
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


def partition_udf(derive_from, format_from, format_to):
    py_format_func = lambda x: sub('jjj', '%j', sub('dd', '%d', sub('mm', '%m',sub('yyyy', '%Y',x.lower()))))
    py_format_func1 = lambda x: sub('dd', '%-d', sub('mm', '%-m',sub('yyyy', '%Y',x.lower())))
    f = py_format_func(format_from)
    t = py_format_func1(format_to)
    return datetime.strptime(str(derive_from).split()[0], f).strftime(t)

def stdin_write_utf8(file, input):
    input_string = input.encode(encoding='utf-8')
    file.stdin.write(input_string)