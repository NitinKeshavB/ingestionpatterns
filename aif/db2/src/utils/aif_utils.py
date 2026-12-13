import time

from src.utils.Storage import AzureStorage
from src.utils.df_utils import run_cmd, log_error, log_info, log_warn, get_table_location, drop_table

DB2_MAX_RETRIES = 3
DB2_RETRY_DELAY_SECONDS = 5
DB2_CONNECTION_TIMEOUT_SECONDS = 5

# Overridable via --options, eg. db2_max_retries:5,db2_retry_delay_seconds:10,db2_connection_timeout:120
DB2_OPTIONS = {
    'db2_max_retries': DB2_MAX_RETRIES,
    'db2_retry_delay_seconds': DB2_RETRY_DELAY_SECONDS,
    'db2_connection_timeout': DB2_CONNECTION_TIMEOUT_SECONDS,
}


def set_db2_options(options):
    # options: "key:value,key:value" string from --options; unknown keys are ignored, missing keys keep defaults
    if not options:
        return
    for pair in options.split(","):
        key, sep, value = pair.partition(":")
        key = key.strip()
        if sep and key in DB2_OPTIONS:
            DB2_OPTIONS[key] = int(value.strip())


def retry_on_db_failure(func, max_retries=None, retry_delay=None):
    # DB2 connections intermittently fail (timeouts, dropped connections); retry transparently before giving up.
    max_retries = DB2_OPTIONS['db2_max_retries'] if max_retries is None else max_retries
    retry_delay = DB2_OPTIONS['db2_retry_delay_seconds'] if retry_delay is None else retry_delay
    attempt = 0
    while True:
        attempt += 1
        try:
            return func()
        except Exception as e:
            if attempt >= max_retries:
                log_error("DB2 operation failed after {} attempts: {}".format(attempt, str(e)))
                raise
            log_warn("DB2 operation failed (attempt {}/{}): {}. Retrying in {}s...".format(
                attempt, max_retries, str(e), retry_delay))
            time.sleep(retry_delay)


def get_min_max(conn_string, query, properties, hc):
    out = retry_on_db_failure(lambda: hc.read.jdbc(url=conn_string,
                       table=query, properties=properties).collect())
    return (0 if out[0][0] == None else out[0][0], 0 if out[0][1] == None else out[0][1])


def get_password(in_feed, env_prop, sc):
    storage = AzureStorage.get_storage_instance()
    hadoop_conf = storage.hadoop_conf
    pswd = ""
    # hadoop_conf = sc._jsc.hadoopConfiguration()
    hadoop_conf.set("hadoop.security.credential.provider.path", env_prop['credential_file'])
    alias = hadoop_conf.getPassword(env_prop['db_pwd'])
    pswd = ''.join(list(map(lambda x: x, alias)))
    return pswd


def get_connection_string(in_feed, env_prop):
    db = in_feed['source_db']
    timeout = DB2_OPTIONS['db2_connection_timeout']
    conn_string = ""
    if env_prop.get('truststore_credential_file') is not None:
        conn_string = "jdbc:db2://{hostname}:{port}/{db}:sslConnection=true;connectionTimeout={timeout};".format(
            hostname=env_prop['db_host'], db=db, port=env_prop['port'], timeout=timeout)
    else:
        conn_string = "jdbc:db2://{hostname}:{port}/{db}:connectionTimeout={timeout};".format(
            hostname=env_prop['db_host'], db=db, port=env_prop['port'], timeout=timeout)
    return conn_string


def get_truststore_password(in_feed, env_prop, sc):
    storage = AzureStorage.get_storage_instance()
    hadoop_conf = storage.hadoop_conf
    trst_pswd = ""
    # hadoop_conf = sc._jsc.hadoopConfiguration()
    hadoop_conf.set("hadoop.security.credential.provider.path", env_prop['truststore_credential_file'])
    alias = hadoop_conf.getPassword(env_prop['truststore_db_pwd'])
    trst_pswd = ''.join(list(map(lambda x: x, alias)))
    return trst_pswd


def get_schema(in_feed):
    table = in_feed['source_table']
    lists_of_schema_table = table.split(".")

    schema = lists_of_schema_table[0]
    table = lists_of_schema_table[1]
    if 'db_version' in in_feed.keys():
        if in_feed['db_version'] == 'AS400':
            schema = "(SELECT TT.column_name as column_name,case when lower(TT.DATA_TYPE) in ('decimal','numeric','decfloat','blob','xml','money','date','datetime', 'text','nchar', 'ntext', 'binary', 'image', 'varbinary','char','bit','varchar', 'datetime2','time','timestmp','clob') then 'String' else DATA_TYPE end as data_type FROM QSYS2.SYSCOLUMNS as TT WHERE TT.TABLE_NAME='{table}' AND TT.TABLE_SCHEMA='{schema}' ORDER BY TT.ORDINAL_POSITION) as T".format(
                table=table, schema=schema)
    else:
        schema = "(SELECT TT.NAME as column_name,case when lower(TT.COLTYPE) in ('decimal','decfloat','blob','xml','money','date','datetime', 'text','nchar', 'ntext', 'binary', 'image', 'varbinary','char','bit','varchar', 'datetime2','time','timestmp','clob', 'longvar') then 'String' else COLTYPE  end as data_type  FROM SYSIBM.SYSCOLUMNS as TT WHERE TT.TBNAME='{table}' AND TT.TBCREATOR='{schema}' ORDER BY TT.COLNO)  as T".format(
            table=table, schema=schema)

    return schema


def get_rdbms_tbl_schema(in_feed, env_prop, hc, sc):
    # db = in_feed['source_db']
    table = in_feed['source_table']

    pswd = get_password(in_feed, env_prop, sc)
    # conn_string = "jdbc:jtds:sqlserver://{hostname};useNTLMv2=true;domain=corp.aal.au;databaseName={db}".format(
    #     hostname=env_prop['db_host'], db=db)
    conn_string = get_connection_string(in_feed, env_prop)
    # schema = "( SELECT C.name as column_name, case when p.name in ('decimal','money','date','datetime', 'text','nchar', 'ntext', 'binary', 'image', 'varbinary','char','bit','varchar', 'datetime2','time' ) then 'String' when p.name in ('numeric') then 'Decimal(18, 2)' else p.name  end as data_type, column_id   FROM  sys.objects AS T JOIN sys.columns AS C ON T.object_id = C.object_id JOIN sys.types AS P ON C.system_type_id = P.system_type_id WHERE  T.type_desc = 'USER_TABLE' and T.name in('{table}')) as TT " \
    #     .format(table=table)
    schema = get_schema(in_feed)
    log_info(schema)
    if env_prop.get('truststore_credential_file') is not None:
        trst_pswd = get_truststore_password(in_feed, env_prop, sc)
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'],
                      'sslTrustStoreLocation': env_prop['truststore_file_name'], 'sslTrustStorePassword': trst_pswd}
    else:
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver']}
    df = retry_on_db_failure(lambda: hc.read.jdbc(
        url=conn_string,
        table=schema, properties=properties))
    df1 = retry_on_db_failure(lambda: df.select("column_name", "data_type").collect())
    return ','.join(list(map(lambda r: r[0] + '  ' + r[1], df1)))


def get_rdbms_tbl_count(in_feed, env_prop, hc, sc, max_value=None):
    # db = in_feed['source_db']
    table = in_feed['source_table']
    pswd = get_password(in_feed, env_prop, sc)
    # conn_string = "jdbc:jtds:sqlserver://{hostname};useNTLMv2=true;domain=corp.aal.au;databaseName={db}".format(
    #     hostname=env_prop['db_host'], db=db)
    conn_string = get_connection_string(in_feed, env_prop)
    if max_value != None:
        partition_delimter = in_feed.get('partition_delimter', ',')
        temp_value = in_feed['lake_max_column'].split(partition_delimter)
        if len(temp_value) > 1:
            in_feed['where_condition'] = "CASE WHEN LENGTH(trim(" + temp_value[1] + ")) = 6 THEN to_date(" + temp_value[
                0] + " || ' ' || " + temp_value[1] + ",'YYYYDDD HH24MISS') ELSE to_date(" + temp_value[
                                             0] + " || ' ' || '0' || " + temp_value[1] + ",'YYYYDDD HH24MISS') END >"
        query = '''(select count(*) as cnt from {table} where {where_condn}'{max}' ) as T'''.format(table=table,
                                                                                                    where_condn=in_feed[
                                                                                                        'where_condition'],
                                                                                                    max=max_value)
    else:
        query = '''(select count(*) as cnt from {table}) as T'''.format(table=table)
    log_info(query)
    if env_prop.get('truststore_credential_file') is not None:
        trst_pswd = get_truststore_password(in_feed, env_prop, sc)
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'],
                      'sslTrustStoreLocation': env_prop['truststore_file_name'], 'sslTrustStorePassword': trst_pswd}
    else:
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver']}
    df = retry_on_db_failure(lambda: hc.read.jdbc(
        url=conn_string,
        table=query, properties=properties))
    return retry_on_db_failure(lambda: df.collect())[0][0]


def get_columns(in_feed):
    table = in_feed['source_table']
    temp_list = table.split(".")
    schema_name = temp_list[0]
    table_name = temp_list[1]
    if 'db_version' in in_feed.keys():
        if in_feed['db_version'] == 'AS400':
            schema = "(SELECT TT.column_name as column_name FROM QSYS2.SYSCOLUMNS as TT WHERE TT.TBNAME='{table}' AND TT.TABLE_SCHEMA='{schema}' ORDER BY TT.ORDINAL_POSITION)  as T".format(
                table=table_name, schema=schema_name)
    else:
        schema = "(SELECT TT.NAME as column_name FROM SYSIBM.SYSCOLUMNS as TT WHERE TT.TBNAME='{table}' AND TT.TBCREATOR='{schema}' ORDER BY TT.COLNO)  as T".format(
            table=table_name, schema=schema_name)
    return schema


def get_rdbms_tbl_columns(in_feed, env_prop, hc, sc):
    pswd = get_password(in_feed, env_prop, sc)
    conn_string = get_connection_string(in_feed, env_prop)
    columns = get_columns(in_feed)
    # print schema
    if env_prop.get('truststore_credential_file') is not None:
        trst_pswd = get_truststore_password(in_feed, env_prop, sc)
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'],
                      'sslTrustStoreLocation': env_prop['truststore_file_name'], 'sslTrustStorePassword': trst_pswd}
    else:
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver']}
    df = retry_on_db_failure(lambda: hc.read.jdbc(
        url=conn_string,
        table=columns, properties=properties))
    df1 = retry_on_db_failure(lambda: df.select("column_name").collect())
    list_of_columns = list(map(lambda r: r[0], df1))

    return list_of_columns


def handle_rdbms_tbl_col_with_specialchar(in_feed, env_prop, hc, sc, is_schema):
    # Return schema as a string after handling special characters in the column names

    col_special_char_list = in_feed.get('special_chars_in_column').split(";")

    col_special_char_dict = {}
    for each in col_special_char_list:
        key_element = each[0]
        value_element = each[2:]
        col_special_char_dict.update({key_element: value_element})

    if is_schema:

        schema = get_rdbms_tbl_schema(in_feed, env_prop, hc, sc)

        for k, v in col_special_char_dict.items():
            schema = schema.replace(k, v)

        return schema
    # Just return the column list as a string
    else:
        columns = get_rdbms_tbl_columns(in_feed, env_prop, hc, sc)

        col_list_string = ''
        col_list = []
        for each in columns:
            col_replace = each
            for k, v in col_special_char_dict.items():
                col_replace = col_replace.replace(k, v)
            col_list.append(each + ' as ' + col_replace)

        col_list_string = ",".join(col_list)

        return col_list_string


def get_custom_column_functions(in_feed, columns):
    raw = in_feed.get("column_function", "").strip()

    # If no custom SQL function is provided, return default SELECT list
    if raw == "":
        return ", ".join([f"{col} AS {col}" for col in columns])

    # Parse custom SQL
    custom_map = {}
    for item in raw.split(";"):
        if "=" in item:
            key, value = item.split("=", 1)
            custom_map[key.strip()] = value.strip()

    # Build SELECT list
    col_list = []
    for col in columns:
        if col in custom_map:
            col_list.append(f"{custom_map[col]} AS {col}")
        else:
            col_list.append(f"{col} AS {col}")

    col_list_string = ", ".join(col_list)
    log_info("COL_FUNC: Modified column function list = {}".format(col_list_string))

    return col_list_string


def query_with_column_function(in_feed, query, env_prop, hc, sc):
    log_info("COL_FUNC: Original query before column_function: " + query)

    # Get column list from source table
    columns = get_rdbms_tbl_columns(in_feed, env_prop, hc, sc)

    # Transform column list
    col_list_string = get_custom_column_functions(in_feed, columns)

    # Replace the SELECT list
    if "A.*" in query:
        query = query.replace("A.*", col_list_string, 1)
    else:
        query = query.replace("select *", "select " + col_list_string, 1)

    log_info("COL_FUNC: Final query after column_function: " + query)

    return query


def get_spark_df_full_load(in_feed, env_prop, hc, sc, schema):
    # db = in_feed['source_db']
    table = in_feed['source_table']
    split_by_column = in_feed['split_column']
    pswd = get_password(in_feed, env_prop, sc)
    # conn_string = "jdbc:jtds:sqlserver://{hostname};useNTLMv2=true;domain=corp.aal.au;databaseName={db}".format(
    #     hostname=env_prop['db_host'], db=db)
    conn_string = get_connection_string(in_feed, env_prop)

    if env_prop.get('truststore_credential_file') is not None:
        trst_pswd = get_truststore_password(in_feed, env_prop, sc)
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'],
                      'customSchema': schema, 'sslTrustStoreLocation': env_prop['truststore_file_name'],
                      'sslTrustStorePassword': trst_pswd}
    else:
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'],
                      'customSchema': schema}
    if in_feed['where_condition'] != '':
        whr_cndn = in_feed['where_condition']
    else:
        whr_cndn = "1=1"
    if str(split_by_column).strip() != '':
        query = '''(select min({column}) as min ,max({column}) as max from {table} where {whr_cndn}) as T'''.format(
            column=split_by_column, table=table, whr_cndn=whr_cndn)
        log_info(query)

        (min_value, max_value) = get_min_max(conn_string, query, properties, hc)
        df = retry_on_db_failure(lambda: hc.read.jdbc(
            url=conn_string,
            table=table, numPartitions=in_feed['no_of_mappers'], column=split_by_column, lowerBound=min_value,
            upperBound=max_value,
            properties=properties))
    else:
        max_query = '''(select count(1) as cnt from {table} where {whr_cndn}) as T'''.format(table=table,
                                                                                             whr_cndn=whr_cndn)
        log_info(max_query)
        max_value = retry_on_db_failure(lambda: hc.read.jdbc(url=conn_string,
                                 table=max_query, properties=properties).collect())
        log_info(max_value[0][0])

        is_column_list_string_flag = 0
        # Logger Column_function
        log_info("COL_FUNC: column_function value = '{}'".format(in_feed.get("column_function", "")))

        # CUSTOM COLUMN FUCNTION
        if in_feed.get("column_function", "").strip() != "":
            log_info("COL_FUNC: Custom SQL function block triggered")
            columns = get_rdbms_tbl_columns(in_feed, env_prop, hc, sc)
            col_list_string = get_custom_column_functions(in_feed, columns)

            query = '''(SELECT ROW_NUMBER() over(order BY {column}) AS row_num, {column_names}
                        FROM {table} where {whr_cndn}) as T'''.format(
                column_names=col_list_string,
                column=in_feed['partition_deriving_columns'],
                table=table,
                whr_cndn=whr_cndn)

            log_info("COL_FUNC: CUSTOM SQL FUNCTION block = {}".format(query))

        elif in_feed.get('is_col_has_special_char', 'N') == 'Y':
            col_list_string = handle_rdbms_tbl_col_with_specialchar(
                in_feed, env_prop, hc, sc, is_column_list_string_flag
            )

            query = '''(SELECT ROW_NUMBER() over(order BY {column}) AS row_num, {column_names}
                        FROM {table} where {whr_cndn}) as T'''.format(
                column_names=col_list_string,
                column=in_feed['partition_deriving_columns'],
                table=table,
                whr_cndn=whr_cndn)

            log_info("COL_FUNC: SQL SPECIAL CHAR block = {}".format(query))

        else:
            query = '''(SELECT ROW_NUMBER() over(order BY {column}) AS row_num, A.*
                        FROM {table} A where {whr_cndn}) as T'''.format(
                column=in_feed['partition_deriving_columns'],
                table=table,
                whr_cndn=whr_cndn)

            log_info("COL_FUNC: SQL default block = {}".format(query))

        if max_value[0][0] != 0:
            upper_bnd = max_value[0][0]
        else:
            upper_bnd = 1
        df = retry_on_db_failure(lambda: hc.read.jdbc(
            url=conn_string,
            table=query, numPartitions=in_feed['no_of_mappers'], column="row_num", lowerBound=1,
            upperBound=upper_bnd,
            properties=properties))
    return df


def get_spark_df_incremental_load(in_feed, env_prop, max_value, hc, sc, schema):
    db = in_feed['source_db']
    table = in_feed['source_table']
    split_by_column = in_feed['split_column']
    pswd = get_password(in_feed, env_prop, sc)
    # conn_string = "jdbc:jtds:sqlserver://{hostname};useNTLMv2=true;domain=corp.aal.au;databaseName={db}".format(
    #     hostname=env_prop['db_host'], db=db)
    conn_string = get_connection_string(in_feed, env_prop)

    if env_prop.get('truststore_credential_file') is not None:
        trst_pswd = get_truststore_password(in_feed, env_prop, sc)
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'],
                      'customSchema': schema, 'sslTrustStoreLocation': env_prop['truststore_file_name'],
                      'sslTrustStorePassword': trst_pswd}
    else:
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'],
                      'customSchema': schema}
    partition_delimter = in_feed.get('partition_delimter', ',')
    temp_value = in_feed['lake_max_column'].split(partition_delimter)
    if len(temp_value) > 1:
        in_feed['where_condition'] = "CASE WHEN LENGTH(trim(" + temp_value[1] + ")) = 6 THEN to_date(" + temp_value[
            0] + " || ' ' || " + temp_value[1] + ",'YYYYDDD HH24MISS') ELSE to_date(" + temp_value[
                                         0] + " || ' ' || '0' || " + temp_value[1] + ",'YYYYDDD HH24MISS') END >"

    # COLUMN FUNCTION CHECK
    log_info("COL_FUNC: column_function value = '{}'".format(in_feed.get("column_function", "")))
    is_column_function = in_feed.get("column_function", "").strip() != ""
    log_info(f"COL_FUNC: is column_function enabled = {in_feed.get('column_function', None)}")

    if str(split_by_column).strip() != '':
        min_max_query = '''(select min({column}) as min,max({column}) as max from {table} where {whr_cndn}  '{max_value}') as T'''.format(
            column=split_by_column, table=table, whr_cndn=in_feed['where_condition'], max_value=max_value)
        log_info(min_max_query)

        query = '''(select * from {table} where {whr_cndn} '{max_value}') as TT'''.format(table=table,
                                                                                          whr_cndn=in_feed[
                                                                                              'where_condition'],
                                                                                          max_value=max_value)
        log_info(query)

        # Apply column function if enabled
        if is_column_function:
            log_info(f"COL_FUNC: Query before column_function = {query}")
            query = query_with_column_function(in_feed, query, env_prop, hc, sc)
            log_info(f"COL_FUNC: Query after column_function = {query}")
        else:
            log_info("COL_FUNC: column_function NOT enabled in split block")

        (min_value, max_value) = get_min_max(conn_string, min_max_query, properties, hc)

        log_info(min_value)

        log_info(max_value)
        df = retry_on_db_failure(lambda: hc.read.jdbc(
            url=conn_string,
            table=query, numPartitions=in_feed['no_of_mappers'], column=split_by_column, lowerBound=min_value,
            upperBound=max_value,
            properties=properties))
    else:
        max_query = '''(select count(1) as cnt from {table} where {whr_cndn}  '{max_value}') as T'''.format(
            column=split_by_column, table=table, whr_cndn=in_feed['where_condition'], max_value=max_value)
        log_info(max_query)
        query = '''(SELECT ROW_NUMBER() over(order BY {column}) AS row_num, A.* FROM {table} A where {whr_cndn} '{max_value}') as TT'''.format(
            table=table,
            whr_cndn=in_feed[
                'where_condition'],
            column=
            in_feed[
                'partition_deriving_columns'],
            max_value=max_value)
        log_info(query)

        # Apply column function if enabled
        if is_column_function:
            log_info(f"COL_FUNC: Query before column_function = {query}")
            query = query_with_column_function(in_feed, query, env_prop, hc, sc)
            log_info(f"COL_FUNC: Query after column_function = {query}")
        else:
            log_info("COL_FUNC: column_function NOT enabled in default block")

        max_value = retry_on_db_failure(lambda: hc.read.jdbc(url=conn_string,
                                 table=max_query, properties=properties).collect())
        log_info(max_value[0][0])
        if max_value[0][0] != 0:
            upper_bnd = max_value[0][0]
        else:
            upper_bnd = 1
        df = retry_on_db_failure(lambda: hc.read.jdbc(
            url=conn_string,
            table=query, numPartitions=in_feed['no_of_mappers'], column="row_num", lowerBound=1,
            upperBound=upper_bnd,
            properties=properties))
    return df