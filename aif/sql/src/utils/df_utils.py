#!/bin/python
import operator
import os
from datetime import *
from subprocess import PIPE, STDOUT, Popen

import pyspark.sql.functions as F
from dateutil.relativedelta import relativedelta


def aif_meta_write(meta_wb,aif_meta, status):
    try:
        aif_meta.status = status
        aif_meta.end_time = date_time_now()
        stdin_write_utf8(meta_wb, aif_meta.__str__())
    except Exception as e:  # noqa: BLE001
        print(f"Failed to write aif_meta: {e}")

def add_unique_id(df, pk_column, pk_initial):
    index_df = df.withColumn("index", F.monotonically_increasing_id())
    index_df = index_df.withColumn(pk_column, (F.col('index') + F.lit(pk_initial)).cast('int')).drop('index')
    return index_df


def create_sha_field(df, excluded_columns=None):
    if excluded_columns is None:
        excluded_columns = []
    filtered_type = filter(lambda x: x[0] not in excluded_columns, df.dtypes)
    print(filtered_type)
    return df.withColumn("rec_sha", F.sha2(F.concat_ws("||", *(df[col_dtypes[0]] if "array" in col_dtypes[1] else col_dtypes[0] for col_dtypes in filtered_type)), 256))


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


# Datetime patterns for the Spark 3 parser: SimpleDateFormat was lenient, java.time is not.
# Lowercase `mm` (minute) is mapped to `M` (month) when the pattern has no hour, and the input is cut to the width the pattern can consume.
# An unrecognised pattern letter raises instead of passing through.
_PATTERN_HOUR_LETTERS = "HhKk"
_PATTERN_KNOWN_LETTERS = "yuMdHhKkmsS"


def _datetime_pattern_runs(pattern):
    """Split a datetime pattern into runs: consecutive identical letters, or one literal character."""
    if "'" in pattern:
        # java.time quotes literal text as '...', which breaks the width calculation; no feed uses it, so refuse.
        raise ValueError("datetime pattern '{}' contains a quoted literal, which is not supported here".format(pattern))
    runs = []
    for ch in pattern:
        if ch.isalpha() and runs and runs[-1][0] == ch:
            runs[-1] += ch
        else:
            runs.append(ch)
    unknown = sorted({r[0] for r in runs if r[0].isalpha() and r[0] not in _PATTERN_KNOWN_LETTERS})
    if unknown:
        raise ValueError(
            "datetime pattern '{}' uses field letter(s) {} that this translation does not know. Add "
            "them deliberately -- guessing at a pattern letter is how a wrong partition value gets "
            "written with nothing failing.".format(pattern, ",".join(unknown)))
    # `MMM` or longer is a text month (variable width) and breaks the width calculation; no feed uses it, so refuse.
    if any(r[0] == "M" and len(r) >= 3 for r in runs):
        raise ValueError(
            "datetime pattern '{}' uses a text month (MMM/MMMM), whose width is not fixed. The prefix "
            "width computed here assumes fixed-width numeric fields.".format(pattern))
    return runs


def normalise_datetime_pattern(pattern):
    """Rewrite a SimpleDateFormat-era pattern so the Spark 3 parser reads it the way 2.4 did."""
    runs = _datetime_pattern_runs(pattern)
    if any(r[0] in _PATTERN_HOUR_LETTERS for r in runs):
        return pattern
    return "".join("M" * len(r) if r[0] == "m" else r for r in runs)


def datetime_pattern_width(pattern):
    """How much input the pattern can consume: fixed-width fields plus one char per literal."""
    return sum(len(r) for r in _datetime_pattern_runs(pattern))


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
        
def parse_hive_ddl_fields(schema_ddl):
    """Split a "name  type[,name  type]..." Hive DDL fragment into (name, type) pairs.

    Splits on TOP-LEVEL commas only: get_rdbms_tbl_schema emits `Decimal(18, 2)`, whose comma would
    otherwise cut one column in half and swallow the rest of the schema with it.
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


# `insert overwrite ... select *` coerces columns by position; Spark 3 (ANSI store assignment) rejects narrowing casts, so cast each column explicitly.
# Projects by name and fails loudly if the DDL and DataFrame columns differ.
# Spark 2.4 printed timestamp strings in minimal form (at most 3 fractional digits, trailing zeros stripped); with the JDBC driver rendering them, Spark 3 pads to the column scale.
# These rewrites strip the trailing zeros to reproduce 2.4's output. They are string transforms on purpose and only ever delete trailing zeros.
# `(?![0-9])` is required so the zero-stripping cannot eat a non-trailing digit (e.g. `.601`, `.001`).
_SPARK_24_FRACTION_REWRITES = (
    ("([0-9]{2}:[0-9]{2}:[0-9]{2}[.][0-9]*[1-9])0+(?![0-9])", "$1"),   # 1. strip TRAILING zeros
    ("([0-9]{2}:[0-9]{2}:[0-9]{2})[.]0+(?![0-9])", "$1"),              # 2. drop an all-zero fraction
)


def _compose_rewrites(column_name, rewrites):
    """Chain one regexp_replace per (pattern, replacement) pair over a backquoted column.

    Composed with %, not .format() or an f-string: several of these patterns contain a literal
    `{2}`, which both of those would read as a replacement field and fail on. The first pair in
    `rewrites` becomes the INNERMOST call, so it is the first one applied at runtime -- the list
    order is the execution order, not just the printed order.
    """
    expr = "`%s`" % column_name
    for pattern, replacement in rewrites:
        expr = "regexp_replace(%s, '%s', '%s')" % (expr, pattern, replacement)
    return expr


def spark_24_fraction_expr(column_name):
    """A Spark SQL expression rendering `column_name`'s fraction the way Spark 2.4 rendered it."""
    return _compose_rewrites(column_name, _SPARK_24_FRACTION_REWRITES)


# SQL Server `time`: mssql-jdbc returns a Timestamp based at 1900-01-01. To match 2.4, add the date base, truncate the 7th fractional digit, then apply the fraction rewrites.
# The date base is an anchored rewrite (not concat) so the transform stays idempotent.
_SPARK_24_TIME_REWRITES = (
    ("([0-9]{2}:[0-9]{2}:[0-9]{2}[.][0-9]{6})[0-9]+", "$1"),           # 0. truncate to microseconds
    ("^([0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]+)?)$", "1900-01-01 $1"),   # 1. prefix the measured date base
) + _SPARK_24_FRACTION_REWRITES


def spark_24_time_expr(column_name):
    """A Spark SQL expression rendering `column_name` the way Spark 2.4 rendered a SQL Server TIME."""
    return _compose_rewrites(column_name, _SPARK_24_TIME_REWRITES)


# Dispatch for cast_projection's column_kinds; an unknown kind raises instead of silently doing nothing.
_COLUMN_KIND_EXPR = {
    "fraction": spark_24_fraction_expr,
    "time": spark_24_time_expr,
}


def cast_projection(schema_ddl, df_columns, column_kinds=()):
    """An explicit `cast(col as type) as col` select list for every column in a Hive DDL fragment.

    `column_kinds` says which rewrite, if any, wraps a column before its cast. Two shapes:

      * a mapping {lower(name): kind}, kind one of "fraction" (spark_24_fraction_expr) or "time"
        (spark_24_time_expr);
      * a bare iterable of names, meaning "fraction" for every one of them -- kept for every caller
        written before the time rewrite existed, so it keeps today's projection exactly.

    Empty by default, so a caller that names nothing keeps today's projection exactly.
    """
    fields = parse_hive_ddl_fields(schema_ddl)
    # Case-insensitive: Hive DDL and JDBC need not agree on case.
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
    # Lowered to match ddl_names above, for the same reason.
    if isinstance(column_kinds, dict):
        kinds = {str(k).lower(): v for k, v in column_kinds.items()}
    else:
        kinds = {str(c).lower(): "fraction" for c in column_kinds}
    # Subset check: a name with no DDL column means the type plumbing has drifted.
    unknown = sorted(set(kinds) - set(ddl_names))
    if unknown:
        raise ValueError(
            "asked to re-render column(s) {} that the table DDL does not contain, so the rewrite "
            "would silently not happen. DDL columns: {}.".format(unknown, ddl_names))
    # A typo'd kind must not become a silently-unfired fix either -- same spirit as the guard above.
    bad_kinds = sorted(set(kinds.values()) - set(_COLUMN_KIND_EXPR))
    if bad_kinds:
        raise ValueError(
            "column_kinds names kind(s) {} that no rewrite is registered for. Known kinds: {}."
            .format(bad_kinds, sorted(_COLUMN_KIND_EXPR)))
    return ", ".join(
        "cast({} as {}) as `{}`".format(
            _COLUMN_KIND_EXPR[kinds[name.lower()]](name) if name.lower() in kinds
            else "`{}`".format(name),
            dtype, name)
        for name, dtype in fields)


def stdin_write_utf8(file, input):
    input_string = input.encode(encoding='utf-8')
    file.stdin.write(input_string)
