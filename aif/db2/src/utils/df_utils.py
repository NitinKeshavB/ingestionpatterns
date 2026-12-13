#!/bin/python
import operator
import os
from datetime import *
from re import sub
from subprocess import PIPE, STDOUT, Popen

import pyspark.sql.functions as F
from dateutil.relativedelta import relativedelta


def aif_meta_write(meta_wb,aif_meta, status):
    aif_meta.status = status
    aif_meta.end_time = date_time_now()
    stdin_write_utf8(meta_wb, aif_meta.__str__())
    #meta_wb.stdin.write(aif_meta.__str__().encode())

def add_unique_id(df, pk_column, pk_initial):
    """Function Df - Data Frame, pk_column - Primary key column which should have unique id , pk_initial -
        Maximum value for current Primary key column"""
    #res_df = StructType(df.schema.fields + [StructField(pk_column, IntegerType(), False)])
    index_df = df.withColumn("index", F.monotonically_increasing_id())
    index_df = index_df.withColumn(pk_column, (F.col('index') + F.lit(pk_initial)).cast('int')).drop('index')
    return index_df


def create_sha_field(df, excluded_columns=None):
    # No caller in this module (kept because the sibling modules define it). Mutable default removed and `filter` materialised so the log line and concat_ws see a list.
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
    tables = list(map(lambda t: t.name, hc.catalog.listTables()))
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


def parse_hive_ddl_fields(schema_ddl):
    """Split a "name  type[,name  type]..." Hive DDL fragment into (name, type) pairs.

    Splits on TOP-LEVEL commas only. No type this module emits is parenthesised today -- get_schema
    maps every DB2 type with a length or scale to String -- but a parenthesised type is one type-map
    edit away, and a comma inside `Decimal(18, 2)` would otherwise cut one column in half and swallow
    the rest of the schema with it.

    Whitespace is collapsed by split(), which matters here rather than being incidental:
    SYSIBM.SYSCOLUMNS.COLTYPE is CHAR(8), so DB2 returns it BLANK-PADDED, and the CASE expression in
    get_schema widens even its 'String' literal to CHAR(8). get_rdbms_tbl_schema then joins
    `name + '  ' + type`, so the fragment that arrives here reads `ID  INTEGER  ,NAME  String  `.
    """
    fields = []
    depth = 0
    current = []
    for ch in schema_ddl:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        if ch == "," and depth == 0:
            fields.append("".join(current))
            current = []
        else:
            current.append(ch)
    fields.append("".join(current))
    parsed = []
    for field in fields:
        parts = field.split()
        if len(parts) < 2:
            raise ValueError(
                "cannot read a column name and a type out of '{}' in schema '{}'".format(field, schema_ddl))
        parsed.append((parts[0].strip("`"), " ".join(parts[1:])))
    return parsed


def cast_projection(schema_ddl, df_columns):
    """An explicit `cast(col as type) as col` select list for every column in a Hive DDL fragment."""
    fields = parse_hive_ddl_fields(schema_ddl)
    # Case-insensitive: DB2 stores unquoted identifiers upper-case while generate_sql_masking_df lowercases column names.
    ddl_names = [name.lower() for name, _ in fields]
    have = [str(c).lower() for c in df_columns]
    if sorted(ddl_names) != sorted(have):
        # Counts are included because a duplicate name leaves both set differences empty.
        raise ValueError(
            "the DataFrame does not match the table DDL, so an insert would write the wrong columns. "
            "DDL has {} column(s), the DataFrame {}. In the DDL and not the data: {}. In the data and "
            "not the DDL: {}. DDL columns: {}. DataFrame columns: {}.".format(
                len(ddl_names), len(have),
                [n for n in ddl_names if n not in have] or "none",
                [c for c in have if c not in ddl_names] or "none",
                ddl_names, have))
    return ", ".join(f"cast(`{name}` as {dtype}) as `{name}`" for name, dtype in fields)


def partition_udf(derive_from, format_from, format_to):
    py_format_func = lambda x: sub('jjj', '%j', sub('dd', '%d', sub('mm', '%m',sub('yyyy', '%Y',x.lower()))))
    py_format_func1 = lambda x: sub('dd', '%-d', sub('mm', '%-m',sub('yyyy', '%Y',x.lower())))
    f = py_format_func(format_from)
    t = py_format_func1(format_to)
    return datetime.strptime(str(derive_from).split()[0], f).strftime(t)

def stdin_write_utf8(file, input):
    input_string = input.encode(encoding='utf-8')
    file.stdin.write(input_string)