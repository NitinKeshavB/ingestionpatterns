# ****************************************************************************
# Name: aif_utils.py
# Desc: Allianz Ingestion Framework utility functions for SQL Server
# ****************************************************************************
from src.utils.df_utils import log_info, log_warn
from src.utils.Storage import AzureStorage

# Name the SQL Server JDBC driver explicitly: in yarn cluster mode DriverManager does not see a jar shipped with --jars ("No suitable driver").
MSSQL_JDBC_DRIVER = "com.microsoft.sqlserver.jdbc.SQLServerDriver"


# ----------------------------------------------------------------------------
# SQL Query Functions
# ----------------------------------------------------------------------------
def get_sql_server_query_keyword_list():
    # Returns a list of sql server keywords that when returned as a column name may cause a sql query to fail
    # Add to this as more keywords are required
    keyword_lst = ["key"]
    return keyword_lst


def list_to_string(lst, separator=",", quotes_value=""):
    # Returns all elements in lst as a string with each element separated by separator
    # If quotes_value is non empty, surround each value with quotes_value (should typically be single or double quotes)
    if len(quotes_value) > 0:
        lstq = [(f"{quotes_value}{elmt}{quotes_value}") for elmt in lst]
        return separator.join(lstq)
    else:
        return separator.join(lst)


def get_sql_server_table_schema_sql(table_name, keyword_lst, quote_col_name=False):
    # -------------------------------------------------------------------------
    # BB 14/09/2021: Returns sql query to extract schema details (columns, data types) for SQL Server table table_name.
    # Params quote_col_name (optional): if True wrap column names that are also sql keywords in []
    # -------------------------------------------------------------------------
    if quote_col_name:
        column_name = """
        case 
            when C.name in ({keywords}) then quotename(C.name) 
            else C.name 
        end as column_name""".format(keywords=list_to_string(keyword_lst, ", ", "'"))
    else:
        column_name = "C.name as column_name"

    sql_query = f"""
    SELECT 
    {column_name},

    case 
        when P.name in ('decimal','money','date','datetime', 'text','nchar', 'ntext', 'binary', 'image', 'varbinary'
                       ,'char','varchar', 'datetime2','timestamp','time','uniqueidentifier','nvarchar'
                       ,'smalldatetime' ) then 'String' 
        when P.name in ('numeric') then 'Decimal(18, 2)' 
        when P.name in ('real') then 'Decimal(18, 8)' 
        when P.name in ('tinyint','smallint','bit') then 'int' 
        else P.name  
    end as data_type,
    column_id, P.name as source_type

    FROM  
    sys.objects AS T 
    JOIN 
    sys.columns AS C 
    ON T.object_id = C.object_id 

    JOIN 
    sys.types AS P 
    ON C.system_type_id = P.system_type_id  AND C.user_type_id = P.user_type_id

    WHERE P.name != 'sysname' 
    and  T.type_desc in ('USER_TABLE','VIEW') 
    and T.name in('{table_name}') 
    """

    return sql_query


# ----------------------------------------------------------------------------
# Utility Functions
# ----------------------------------------------------------------------------
def get_min_max(conn_string, query, properties, hc, in_feed):
    if in_feed['flow_type'] == "ss_hv":
        out = hc.read.jdbc(url=conn_string, table=f"({query}) as T", properties=properties).collect()
    elif in_feed['flow_type'] == "ssaz_hv":
        out = hc.read.format("jdbc").option("url", conn_string).option("driver", MSSQL_JDBC_DRIVER).option("query", query).load()
        out = out.collect()
    log_info("get_min_max query call success ****")
    return (0 if out[0][0] == None else out[0][0], 0 if out[0][1] == None else out[0][1])


def get_password(in_feed, env_prop, sc):
    storage = AzureStorage.get_storage_instance()
    hadoop_conf = storage.hadoop_conf
    hadoop_conf.set("hadoop.security.credential.provider.path", env_prop['credential_file'])
    alias = hadoop_conf.getPassword(env_prop['db_pwd'])
    pswd = ''.join([x for x in alias])
    return pswd


def get_truststore_password(in_feed, env_prop, sc):
    storage = AzureStorage.get_storage_instance()
    hadoop_conf = storage.hadoop_conf
    hadoop_conf.set("hadoop.security.credential.provider.path", env_prop['truststore_credential_file'])
    alias = hadoop_conf.getPassword(env_prop['truststore_db_pwd'])
    trst_pswd = ''.join([x for x in alias])
    return trst_pswd


def get_connection_string(in_feed, env_prop, password=None, truststorepassword=None):
    db = in_feed['source_db']
    conn_string = ""
    if in_feed['flow_type'] == "ss_hv":
        conn_string = "jdbc:jtds:sqlserver://{hostname};useNTLMv2=true;domain=corp.aal.au;databaseName={db}".format(
            hostname=env_prop['db_host'], db=db)
    elif in_feed['flow_type'] == "ssaz_hv":
        conn_parameters = ""
        if "conn_parameters" in env_prop:
            conn_parameters = env_prop["conn_parameters"]
        if "truststore_file_name" in env_prop:
            conn_string = "jdbc:sqlserver://{hostname};database={db};{conn_parameters}user={user};password={password};trustStore={trustStore};trustStorePassword={trustStorePassword};".format(
                hostname=env_prop['db_host'], db=db, user=env_prop["db_user"], password=password,
                conn_parameters=conn_parameters, trustStore=env_prop["truststore_file_name"],
                trustStorePassword=truststorepassword)
        else:
            conn_string = "jdbc:sqlserver://{hostname};database={db};{conn_parameters}user={user};password={password};".format(
                hostname=env_prop['db_host'], db=db, user=env_prop["db_user"], password=password,
                conn_parameters=conn_parameters)
    return conn_string


def get_schema(in_feed, quote_col_name=False):
    # Returns sql to get schema for table nominated in in_feed
    # Params quote_col_name (optional): if True wrap column names that are also sql keywords in []
    table = in_feed['source_table']
    if in_feed['flow_type'] == "ss_hv":
        # BB 14/09/2021: Source query sql from function
        schema = "( " + get_sql_server_table_schema_sql(table, get_sql_server_query_keyword_list(),
                                                        quote_col_name) + ") as TT "
    elif in_feed['flow_type'] == "ssaz_hv":
        schema = get_sql_server_table_schema_sql(table, get_sql_server_query_keyword_list(), quote_col_name)
    return schema


def get_rdbms_tbl_schema(in_feed, env_prop, hc, sc):
    table = in_feed['source_table']

    pswd = get_password(in_feed, env_prop, sc)
    if "truststore_file_name" in env_prop:
        trst_pswd = get_truststore_password(in_feed, env_prop, sc)
    else:
        trst_pswd = ''
    conn_string = get_connection_string(in_feed, env_prop, pswd, trst_pswd)
    schema = get_schema(in_feed)
    log_info(schema)  # BB May duplicate schema query in log file

    if in_feed['flow_type'] == "ss_hv":
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver']}
        df = hc.read.jdbc(
            url=conn_string,
            table=schema, properties=properties)
    elif in_feed['flow_type'] == "ssaz_hv":
        df = hc.read.format("jdbc").option("url", conn_string).option("driver", MSSQL_JDBC_DRIVER).option("query", schema).load()
    exclude_col = in_feed.get('exclude_col', '')
    if str(exclude_col).strip() != '':
        df1 = df.orderBy("column_id").select("column_name", "data_type", "source_type").filter(
            ("column_name not in ({colms})").format(colms=exclude_col)).collect()
    else:
        df1 = df.orderBy("column_id").select("column_name", "data_type", "source_type").collect()

    # source_type is read from the same rows the DDL is built from, so exclude_col filters both.
    ddl = ','.join(map(lambda r: r[0] + '  ' + r[1], df1))
    column_kinds = {}
    for r in df1:
        name, source_type = r[0], str(r[2]).strip().lower()
        if source_type in SQL_SERVER_FRACTIONAL_TYPES:
            column_kinds[name.lower()] = "fraction"
        elif source_type in SQL_SERVER_TIME_TYPES:
            # Driver-gated: the time rewrite is measured against mssql-jdbc only; jTDS `time` columns keep the driver's fraction.
            if env_prop.get('driver') == 'com.microsoft.sqlserver.jdbc.SQLServerDriver':
                column_kinds[name.lower()] = "time"
            else:
                log_warn(
                    "column {} is TIME but driver {} is not gated for the F8 rewrite (only "
                    "com.microsoft.sqlserver.jdbc.SQLServerDriver is measured) -- staging the "
                    "driver's fraction untouched. See tests/migration-findings.md, F8.".format(
                        name, env_prop.get('driver')))
    return (ddl, column_kinds)


# SQL Server source types whose staged text needs its fraction re-rendered as Spark 2.4 did. Keyed on the source type, not the mapped Hive type (all map to String).
# `date`, `timestamp` (rowversion) and `datetimeoffset` are deliberately excluded.
SQL_SERVER_FRACTIONAL_TYPES = ("datetime", "datetime2", "smalldatetime")

# `time` is included for mssql-jdbc only (its getTimestamp() uses a 1900-01-01 base); see get_rdbms_tbl_schema and df_utils.spark_24_time_expr.
SQL_SERVER_TIME_TYPES = ("time",)


def get_rdbms_tbl_count(in_feed, env_prop, hc, sc, max_value=None):
    table = in_feed['source_table']
    pswd = get_password(in_feed, env_prop, sc)
    if "truststore_file_name" in env_prop:
        trst_pswd = get_truststore_password(in_feed, env_prop, sc)
    else:
        trst_pswd = ''
    conn_string = get_connection_string(in_feed, env_prop, pswd, trst_pswd)
    if max_value != None:
        query = "select count(*) as cnt from {table} where {where_condn}'{max}'".format(table=table,
                                                                                        where_condn=in_feed[
                                                                                            'where_condition'],
                                                                                        max=max_value)
    else:
        query = "select count(*) as cnt from {table}".format(table=table)
    log_info(query)

    if in_feed['flow_type'] == "ss_hv":
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver']}
        df = hc.read.jdbc(
            url=conn_string,
            table="({0}) as T".format(query), properties=properties)
    elif in_feed['flow_type'] == "ssaz_hv":
        df = hc.read.format("jdbc").option("url", conn_string).option("driver", MSSQL_JDBC_DRIVER).option("query", query).load()
    return df.collect()[0][0]


def get_columns(in_feed):
    table = in_feed['source_table']
    if in_feed['flow_type'] in ("ss_hv", "ssaz_hv"):
        schema = "SELECT C.name as column_name  FROM  sys.objects AS T JOIN sys.columns AS C ON T.object_id = C.object_id JOIN sys.types AS P ON C.system_type_id = P.system_type_id WHERE  T.type_desc = 'USER_TABLE' and T.name in('{table}')" \
            .format(table=table)

    return schema


def get_rdbms_tbl_columns(in_feed, env_prop, hc, sc):
    pswd = get_password(in_feed, env_prop, sc)
    if "truststore_file_name" in env_prop:
        trst_pswd = get_truststore_password(in_feed, env_prop, sc)
    else:
        trst_pswd = ''
    conn_string = get_connection_string(in_feed, env_prop, pswd, trst_pswd)
    columns = get_columns(in_feed)
    # print schema
    if in_feed['flow_type'] == "ss_hv":
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver']}
        df = hc.read.jdbc(
            url=conn_string,
            table="({0}) as TT".format(columns), properties=properties)
    elif in_feed['flow_type'] == "ssaz_hv":
        df = hc.read.format("jdbc").option("url", conn_string).option("driver", MSSQL_JDBC_DRIVER).option("query", columns).load()
    df1 = df.select("column_name").collect()
    list_of_columns = list(map(lambda r: r[0], df1))

    return list_of_columns


# ----------------------------------------------------------------------------
# Data Ingestion Functions
# ----------------------------------------------------------------------------
def get_spark_df_full_load(in_feed, env_prop, hc, sc, schema):
    # db = in_feed['source_db']
    table = in_feed['source_table']
    split_by_column = in_feed['split_column']
    work_where_condition = in_feed.get('work_where_condition', '')
    pswd = get_password(in_feed, env_prop, sc)
    if "truststore_file_name" in env_prop:
        trst_pswd = get_truststore_password(in_feed, env_prop, sc)
    else:
        trst_pswd = ''
    conn_string = get_connection_string(in_feed, env_prop, pswd, trst_pswd)
    exclude_col = in_feed.get('exclude_col', '')

    if in_feed['select_columns'] != '':
        cols = in_feed['select_columns']
    else:
        db_schema = get_schema(in_feed, True)  # BB 17/09/2021
        log_info(db_schema)
        if in_feed['flow_type'] == "ss_hv":
            properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver']}
            df = hc.read.jdbc(
                url=conn_string,
                table=db_schema, properties=properties)
        elif in_feed['flow_type'] == "ssaz_hv":
            df = hc.read.format("jdbc").option("url", conn_string).option("driver", MSSQL_JDBC_DRIVER).option("query", db_schema).load()

        if str(exclude_col).strip() != '':
            df1 = df.orderBy("column_id").select("column_name").filter(
                ("column_name not in ({colms})").format(colms=exclude_col)).collect()
        else:
            df1 = df.orderBy("column_id").select("column_name").collect()
        cols = ','.join(map(lambda r: r[0], df1))
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'],
                      'customSchema': schema}
    if str(work_where_condition).strip() != '':
        if in_feed['flow_type'] == "ssaz_hv":
            query = "(select {cols} from {table} where {condition}) as subquery".format(table=table,
                                                                                        condition=work_where_condition,
                                                                                        cols=cols)
        else:
            query = "select {cols} from {table} where {condition}".format(table=table, condition=work_where_condition,
                                                                          cols=cols)
        log_info(query)
    else:
        if in_feed['flow_type'] == "ssaz_hv":
            query = "(select {cols} from {table}) as subquery".format(table=table, cols=cols)
        else:
            query = "select {cols} from {table}".format(table=table, cols=cols)
        log_info(query)

    if str(split_by_column).strip() != '':
        if str(work_where_condition).strip() != '':
            min_max_query = "select min({column}) as min ,max({column}) as max from {table} where {condition}".format(
                column=split_by_column, table=table, condition=work_where_condition)
        else:
            min_max_query = "select min({column}) as min ,max({column}) as max from {table}".format(
                column=split_by_column, table=table)

        log_info(min_max_query)
        (min_value, max_value) = get_min_max(conn_string, min_max_query, properties, hc, in_feed)
        log_info("next call started *****")
        log_info(query)

        if in_feed['flow_type'] == "ss_hv":
            df = hc.read.jdbc(
                url=conn_string,
                table="({0}) as TT".format(query), numPartitions=in_feed['no_of_mappers'], column=split_by_column,
                lowerBound=min_value,
                upperBound=max_value,
                properties=properties)
        elif in_feed['flow_type'] == "ssaz_hv":
            # customSchema is required: without it JDBC infers Catalyst types from the driver (`time` -> Timestamp, `bit` -> Boolean) instead of reading the column as String/int.
            df = hc.read.format("jdbc").option("url", conn_string).option("driver", MSSQL_JDBC_DRIVER) \
                .option("partitionColumn", split_by_column) \
                .option("lowerBound", min_value) \
                .option("upperBound", max_value) \
                .option("numPartitions", in_feed['no_of_mappers']) \
                .option("customSchema", schema) \
                .option("dbtable", query).load()
    else:
        log_info(query)
        # Rebuilt because the select_columns branch above never assigns it; customSchema must be present as in every other properties dict.
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'],
                      'customSchema': schema}
        if in_feed['flow_type'] == "ss_hv":
            df = hc.read.jdbc(
                url=conn_string,
                table="({0}) as TT".format(query),
                properties=properties)
        elif in_feed['flow_type'] == "ssaz_hv":
            df = hc.read.format("jdbc").option("url", conn_string).option("driver", MSSQL_JDBC_DRIVER) \
                .option("customSchema", schema) \
                .option("dbtable", query).load()
    return df


def get_spark_df_incremental_load(in_feed, env_prop, max_value, hc, sc, schema):
    db = in_feed['source_db']
    table = in_feed['source_table']
    split_by_column = in_feed['split_column']
    work_where_condition = in_feed.get('work_where_condition', '')
    pswd = get_password(in_feed, env_prop, sc)
    if "truststore_file_name" in env_prop:
        trst_pswd = get_truststore_password(in_feed, env_prop, sc)
    else:
        trst_pswd = ''
    conn_string = get_connection_string(in_feed, env_prop, pswd, trst_pswd)
    exclude_col = in_feed.get('exclude_col', '')
    properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver']}
    db_schema = get_schema(in_feed, True)  # BB 14/09/2021
    log_info(db_schema)
    if in_feed['flow_type'] == "ss_hv":
        df = hc.read.jdbc(
            url=conn_string,
            table=db_schema, properties=properties)
    elif in_feed['flow_type'] == "ssaz_hv":
        log_info("inside get schema")
        df = hc.read.format("jdbc").option("url", conn_string).option("driver", MSSQL_JDBC_DRIVER).option("query", db_schema).load()

    if str(exclude_col).strip() != '':
        df1 = df.orderBy("column_id").select("column_name").filter(
            ("column_name not in ({colms})").format(colms=exclude_col)).collect()
    else:
        df1 = df.orderBy("column_id").select("column_name").collect()

    cols = ','.join(map(lambda r: r[0], df1))

    if str(work_where_condition).strip() != '':
        min_max_query = "select min({column}) as min,max({column}) as max from {table} where {whr_cndn} '{max_value}' and ({work_where_condition})".format(
            column=split_by_column, table=table, whr_cndn=in_feed['where_condition'], max_value=max_value,
            work_where_condition=work_where_condition)
        if in_feed['flow_type'] == "ssaz_hv":
            query = "(select {cols} from {table} where {whr_cndn} '{max_value}' and ({work_where_condition})) as subquery".format(
                table=table, cols=cols, whr_cndn=in_feed['where_condition'], max_value=max_value,
                work_where_condition=work_where_condition)
        else:
            query = "select {cols} from {table} where {whr_cndn} '{max_value}' and ({work_where_condition})".format(
                table=table, cols=cols, whr_cndn=in_feed['where_condition'], max_value=max_value,
                work_where_condition=work_where_condition)
    else:
        min_max_query = "select min({column}) as min,max({column}) as max from {table} where {whr_cndn}  '{max_value}'".format(
            column=split_by_column, table=table, whr_cndn=in_feed['where_condition'], max_value=max_value)
        if in_feed['flow_type'] == "ssaz_hv":
            query = "(select {cols} from {table} where {whr_cndn} '{max_value}') as subquery".format(
                table=table, whr_cndn=in_feed['where_condition'], cols=cols, max_value=max_value)
        else:
            query = "select {cols} from {table} where {whr_cndn} '{max_value}'".format(
                table=table, whr_cndn=in_feed['where_condition'], cols=cols, max_value=max_value)
    log_info(min_max_query)
    log_info(query)
    properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'], 'customSchema': schema}

    if str(split_by_column).strip() != '':
        (min_value, max_value) = get_min_max(conn_string, min_max_query, properties, hc, in_feed)

        log_info(min_value)
        log_info(max_value)

        if in_feed['flow_type'] == "ss_hv":
            df = hc.read.jdbc(
                url=conn_string,
                table="({0}) as TT".format(query), numPartitions=in_feed['no_of_mappers'], column=split_by_column,
                lowerBound=min_value,
                upperBound=max_value,
                properties=properties)
        elif in_feed['flow_type'] == "ssaz_hv":
            # customSchema as in get_spark_df_full_load, so the types do not depend on whether split_column is set.
            df = hc.read.format("jdbc").option("url", conn_string).option("driver", MSSQL_JDBC_DRIVER) \
                .option("partitionColumn", split_by_column) \
                .option("lowerBound", min_value) \
                .option("upperBound", max_value) \
                .option("numPartitions", in_feed['no_of_mappers']) \
                .option("customSchema", schema) \
                .option("dbtable", query).load()
    else:
        if in_feed['flow_type'] == "ss_hv":
            df = hc.read.jdbc(
                url=conn_string,
                table="({0}) as TT".format(query),
                properties=properties)
        elif in_feed['flow_type'] == "ssaz_hv":
            df = hc.read.format("jdbc").option("url", conn_string).option("driver", MSSQL_JDBC_DRIVER).option("customSchema", schema).option("dbtable",
                                                                                                         query).load()
    return df
