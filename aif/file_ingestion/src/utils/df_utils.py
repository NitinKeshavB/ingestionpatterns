#!/bin/python
import glob
import os
import time
from datetime import *
from re import sub
from subprocess import PIPE, STDOUT, Popen

from pyspark.sql.functions import *

from src.utils.Storage import AzureStorage


def aif_meta_write(meta_wb,aif_meta, status):
    aif_meta.status = status
    aif_meta.end_time = date_time_now()
    meta_wb.stdin.write(aif_meta.__str__().encode())

def itmp_meta_write(meta_wb,itmp_meta, status):
    itmp_meta.job_status = status
    itmp_meta.job_end_datetime = date_time_now()
    meta_wb.stdin.write(itmp_meta.__str__().encode())
    
def itmp_write(meta_wb,itmp_meta):
    meta_wb.stdin.write(itmp_meta.__str__().encode())
    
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


def put_hdfs_file(input_path, output_path):
    res = run_cmd('hadoop fs -put -f ' + input_path + " " + output_path)
    return res.exit_code


def put_hdfs_files(input_path, output_path):
    res = run_cmd('hadoop fs -put ' + input_path + " " + output_path)
    return res.exit_code


def chk_hdfs_file(path):
    res = run_cmd('hadoop fs -test -e ' + path)
    return res.exit_code


def chk_hdfs_dir(path):
    res = run_cmd('hadoop fs -test -d ' + path)
    return res.exit_code


def get_hdfs_files_cnt(path, pattern='*'):
    # 2>/dev/null drops the JVM banner; run_cmd merges stderr into stdout, so take the last line (the count)
    res = run_cmd("hdfs dfs -find {} -name '{}' 2>/dev/null | wc -l".format(path, pattern))
    return int(res.stdout.strip().splitlines()[-1].strip())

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

def delete_hdfs_directory(path, skipTrash=False):
    if skipTrash:
        run_cmd("hadoop fs -rm -R -f -skipTrash " + path)
    else:
        run_cmd("hadoop fs -rm -R -f " + path)

def delete_hdfs_file(path):
    run_cmd('hadoop fs -rm ' + path)

def read_hdfs_file_header(sc,file,file_encoding_frmt):
    # hadoop = sc._jvm.org.apache.hadoop
    # conf = hadoop.conf.Configuration()
    # fs = hadoop.fs.FileSystem.get(conf)
    storage = AzureStorage.get_storage_instance()
    hadoop = storage.hadoopjvm
    conf = storage.hadoop_conf
    fs = storage.hadoopfs
    path = hadoop.fs.Path(file)
    if file_encoding_frmt == 'utf-8-sig':
        header = str(fs.open(path).readLine())
        header = header[3:]
    else:
        header = str(fs.open(path).readLine())
    return header
def get_db_location(db, properties_env):
    location = properties_env['db'][db]
    return location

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
    """Split a "name type[,name type]..." Hive DDL fragment into (name, type) pairs.

    Splits on TOP-LEVEL commas only. A `.dic` writes a parameterised type with `|` standing in for
    the comma -- `amount decimal(15|2)` -- and the caller swaps it back before the DDL is emitted,
    so by the time this sees the string the type reads `decimal(15, 2)`. A naive split on every
    comma would cut that column in half and swallow the rest of the schema with it.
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
        # split() with no argument ignores leading and repeated whitespace; `.dic` files contain leading and double spaces that split(" ") turns into an empty name.
        parts = field.split()
        if len(parts) < 2:
            raise ValueError(
                "cannot read a column name and a type out of '{}' in schema '{}'".format(field, schema_ddl))
        parsed.append((parts[0].strip("`"), " ".join(parts[1:])))
    return parsed


# `INSERT OVERWRITE TABLE ... select *` coerces columns by position; Spark 3 (ANSI store assignment) rejects narrowing casts (e.g. STRING into decimal(15,2)), so cast each column explicitly (MD-3).
# Projects by name and fails loudly if the `.dic` columns and the DataFrame columns differ.
def cast_projection(schema_ddl, df_columns):
    """An explicit `cast(col as type) as col` select list for every column in a Hive DDL fragment."""
    fields = parse_hive_ddl_fields(schema_ddl)
    # Case-insensitive: masking lowercases column names while the `.dic` need not be lowercase.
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

def part_fmt_cd_udf(derive_from, format_from, format_to):
    return datetime.strptime(str(derive_from).split()[0], format_from).strftime(format_to)

def get_local_file_list(local_dir, file_name = '', format="csv"):
    '''get the list of files in a local directory as dictionary with metadata last access time, modified time and size.
    input: local_path
    file_name: None or full file name or end with an '*'
    output: list of tuples (file_name, full_path_of_file, access_time and modified_time)
    '''
    try:
        # List all files in directory
        if file_name == '': file_names = [x for x in os.listdir(local_dir) if x.endswith(format) and os.path.isfile(local_dir + '/' + x)]
        # List files that matches with the naming prefix when '*' at the end.
        if file_name != '' and file_name.endswith("*"): file_names = [x for x in os.listdir(local_dir) if x.startswith(file_name[:-1]) and  x.endswith(format)]
        # Check if the file exists
        if file_name != '' and os.path.isfile(local_dir + '/' + file_name) and file_name.endswith(format): file_names = [file_name]
        #return file_names
        if file_names is not None:
            file_list = map(lambda meta_file: [meta_file, os.path.join(local_dir + "/" + meta_file), \
                        datetime.fromtimestamp(os.path.getatime(os.path.join(local_dir + "/" + meta_file))).strftime("%Y-%m-%d %H:%M:%S"), \
                        datetime.fromtimestamp(os.path.getmtime(os.path.join(local_dir + "/" + meta_file))).strftime("%Y-%m-%d %H:%M:%S"), \
                        os.path.getsize(os.path.join(local_dir + "/" + meta_file) )], \
                        file_names)
        return file_list
    except Exception as e:
        log_error("ERROR listing files in local file system")
        log_error(e)


def get_local_files(local_dir, file_name='', format="xml"):
    '''get the list of files in a local directory as dictionary with metadata last access time, modified time and size.
        input: local_path
        file_name: None or full file name or end with an '*'
        output: list of tuples (file_name, full_path_of_file, access_time and modified_time)
    '''
    files = glob.glob('{}{}'.format(local_dir, file_name)) if file_name.endswith(format) else glob.glob('{}{}{}'.format(local_dir, file_name, format))
    return files


def get_hdfs_file_list(sc,hdfs_dir,file_name = ''):
    file_names = None
    try:
        storage = AzureStorage.get_storage_instance()
        hadoop = storage.hadoopjvm
        conf = storage.hadoop_conf
        fs = storage.hadoopfs
        source_loc = hdfs_dir
        path = hadoop.fs.Path(source_loc)
        #paths = map(lambda x: [str(x.getPath()).split('/')[-1],str(x.getPath()),datetime.fromtimestamp(x.getAccessTime()).strftime("%Y-%m-%d %H:%M"),datetime.fromtimestamp(x.getModificationTime()).strftime("%Y-%m-%d %H:%M"),str(x.getLen()) ], fs.get(conf).listStatus(path))
        paths = list(map(lambda x: [str(x.getPath()).split('/')[-1], str(x.getPath()),
                               time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(x.getAccessTime() / 1000)) ,
                               time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(x.getModificationTime() / 1000)) ,
                               str(x.getLen())], fs.get(conf).listStatus(path)))
        source_file_name = file_name
        #All file
        # Comprehensions, not filter(): this module star-imports pyspark.sql.functions, whose filter (3.1+) would shadow the builtin.
        if file_name == '': file_names =  paths
        elif file_name != '' and file_name.endswith("*"): file_names =  [x for x in paths if (source_loc + "/" + source_file_name[:-1]) in x[1]]
        elif file_name != '' and '*' not in source_file_name: file_names = [x for x in paths if x[1].endswith(source_loc + "/" + source_file_name)]
        if file_names is None: log_error("ERROR file not found in HDFS")
        return file_names
    except Exception as e:
        log_error("ERROR retreiving files from HDFS")
        log_error(e)

def remove_special_char(charlist,string_val):
    charlist = charlist.split(";")
    col_special_char_dict = {}
    for each in charlist:
        dic_data = each.split(":")
        key_element = dic_data[0]
        value_element = dic_data[1]
        col_special_char_dict.update({key_element: value_element})
    for k, v in col_special_char_dict.items():
        string_val = string_val.replace(k, v)
    return string_val