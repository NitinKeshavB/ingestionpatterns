from src.utils.Storage import AzureStorage
from src.utils.df_utils import run_cmd, log_error, log_info, log_warn, get_table_location, drop_table

def get_min_max(conn_string, query, properties, hc):
    out = hc.read.jdbc(url=conn_string,
                       table=query, properties=properties).collect()
    return (0 if out[0][0] == None else out[0][0], 0 if out[0][1] == None else out[0][1])


def get_password(env_prop, cred_key):
    storage = AzureStorage.get_storage_instance()
    hadoop_conf = storage.hadoop_conf
    pswd = ""
    #hadoop_conf = sc._jsc.hadoopConfiguration( )
    hadoop_conf.set("hadoop.security.credential.provider.path", env_prop['credential_file'])
    alias = hadoop_conf.getPassword(env_prop[cred_key])
    pswd = ''.join(map(lambda x: x, alias))
    return pswd


def get_connection_string(in_feed, env_prop):
    db = in_feed['source_db']
    conn_string=""
    if in_feed['flow_type'] == "ss_hv":
        conn_string = "jdbc:jtds:sqlserver://{hostname};useNTLMv2=true;domain=corp.aal.au;databaseName={db}".format(
            hostname=env_prop['db_host'], db=db)
    return conn_string


def get_schema(in_feed):
    table = in_feed['source_table']
    if in_feed['flow_type'] == "ss_hv":
        schema = "( SELECT C.name as column_name, case when p.name in ('decimal','money','date','datetime', 'text','nchar', 'ntext', 'binary', 'image', 'varbinary','char','bit','varchar', 'datetime2','time','uniqueidentifier','nvarchar' ) then 'String' when p.name in ('numeric') then 'Decimal(18, 2)' when p.name in ('tinyint') then 'int' else p.name  end as data_type, column_id   FROM  sys.objects AS T JOIN sys.columns AS C ON T.object_id = C.object_id JOIN sys.types AS P ON C.system_type_id = P.system_type_id WHERE p.name != 'sysname' and  T.type_desc = 'USER_TABLE' and T.name in('{table}')) as TT " \
        .format(table=table)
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
    properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver']}
    df = hc.read.jdbc(
        url=conn_string,
        table=schema, properties=properties)
    if in_feed['flow_type'] == "ss_hv":
        df1 = df.orderBy("column_id").select("column_name", "data_type").collect( )
    return ','.join(map(lambda r: r[0] + '  ' + r[1], df1))


def get_rdbms_tbl_count(in_feed, env_prop, hc, sc, max_value=None):
    # db = in_feed['source_db']
    table = in_feed['source_table']
    pswd = get_password(in_feed, env_prop, sc)
    # conn_string = "jdbc:jtds:sqlserver://{hostname};useNTLMv2=true;domain=corp.aal.au;databaseName={db}".format(
    #     hostname=env_prop['db_host'], db=db)
    conn_string = get_connection_string(in_feed, env_prop)
    if max_value != None:
        query = '''(select count(*) as cnt from {table} where {where_condn}'{max}' ) as T'''.format(table=table,
                                                                                                    where_condn=in_feed[
                                                                                                        'where_condition'],
                                                                                                    max=max_value)
    else:
        query = '''(select count(*) as cnt from {table}) as T'''.format(table=table)
    log_info(query)
    properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver']}
    df = hc.read.jdbc(
        url=conn_string,
        table=query, properties=properties)
    return df.collect()[0][0]


def get_columns(in_feed):
    table = in_feed['source_table']
    if in_feed['flow_type'] == "ss_hv":
        schema = "( SELECT C.name as column_name  FROM  sys.objects AS T JOIN sys.columns AS C ON T.object_id = C.object_id JOIN sys.types AS P ON C.system_type_id = P.system_type_id WHERE  T.type_desc = 'USER_TABLE' and T.name in('{table}')) as TT " \
            .format(table=table)

    return schema


def get_rdbms_tbl_columns(in_feed, env_prop, hc, sc):
    pswd = get_password(in_feed, env_prop, sc)
    conn_string = get_connection_string(in_feed, env_prop)
    columns = get_columns(in_feed)
    # print schema
    properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver']}
    df = hc.read.jdbc(
        url=conn_string,
        table=columns, properties=properties)
    df1 = df.select("column_name").collect()
    list_of_columns = map(lambda r: r[0], df1)

    return list_of_columns


def get_spark_df_full_load(in_feed, env_prop, hc, sc, schema):
    # db = in_feed['source_db']
    table = in_feed['source_table']
    split_by_column = in_feed['split_column']
    pswd = get_password(in_feed, env_prop, sc)
    # conn_string = "jdbc:jtds:sqlserver://{hostname};useNTLMv2=true;domain=corp.aal.au;databaseName={db}".format(
    #     hostname=env_prop['db_host'], db=db)
    conn_string = get_connection_string(in_feed, env_prop)

    properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'], 'customSchema': schema}


    if str(split_by_column).strip() != '':
        query = '''(select min({column}) as min ,max({column}) as max from {table}) as T'''.format(
            column=split_by_column, table=table)
        log_info(query)

        (min_value, max_value) = get_min_max(conn_string, query, properties, hc)
        df = hc.read.jdbc(
            url=conn_string,
            table=table, numPartitions=in_feed['no_of_mappers'], column=split_by_column, lowerBound=min_value,
            upperBound=max_value,
            properties=properties)
    else:
        df = hc.read.jdbc(
            url=conn_string,
            table=table,
            properties=properties)

    return df


def get_spark_df_incremental_load(in_feed, env_prop, max_value, hc, sc,schema):
    db = in_feed['source_db']
    table = in_feed['source_table']
    split_by_column = in_feed['split_column']
    pswd = get_password(in_feed, env_prop, sc)
    # conn_string = "jdbc:jtds:sqlserver://{hostname};useNTLMv2=true;domain=corp.aal.au;databaseName={db}".format(
    #     hostname=env_prop['db_host'], db=db)
    conn_string = get_connection_string(in_feed, env_prop)
    min_max_query = '''(select min({column}) as min,max({column}) as max from {table} where {whr_cndn}  '{max_value}') as T'''.format(
        column=split_by_column, table=table, whr_cndn=in_feed['where_condition'], max_value=max_value)
    log_info(min_max_query)

    query = '''(select * from {table} where {whr_cndn} '{max_value}') as TT'''.format(table=table,
                                                                                      whr_cndn=in_feed[
                                                                                          'where_condition'],
                                                                                      max_value=max_value)
    log_info(query)
    properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'], 'customSchema': schema}

    if str(split_by_column).strip() != '':
        (min_value, max_value) = get_min_max(conn_string, min_max_query, properties, hc)

        log_info(min_value)

        log_info(max_value)
        df = hc.read.jdbc(
            url=conn_string,
            table=query, numPartitions=in_feed['no_of_mappers'], column=split_by_column, lowerBound=min_value,
            upperBound=max_value,
            properties=properties)
    else:
        df = hc.read.jdbc(
            url=conn_string,
            table=query,
            properties=properties)
    return df


def get_header(properties):
   try:
        if properties.get('credential_file'):
            dp_key = get_password(properties, 'db_pwd')
            properties['header']['Authorization'] = properties['header'].get('Authorization').format(dp_key=dp_key)
        return properties['header']
   except Exception as e:
        log_warn(f"Error in fetching header {str(e)}")
        return None

def trigger_notification(content, context):
    cmd = f"echo \"{content}\" | /sbin/sendmail -t"
    result = run_cmd(cmd)
    if result.exit_code == 0:
        print(f"{context}: notification succeeded")
    else:
        print(f"{context}: succeeded but send notification failed!!!")
        print(f"stderr: {result.stderr}")
        print(f"stdout: {result.stdout}")

def send_missing_columns_notification(properties, env, active_dt, context="email"):
    if not properties.get('missing_mandatory_columns_list'):
        return
    summary_lines = ["<ul>"]
    print(properties['missing_mandatory_columns_list'].items())
    for tbl, cols in properties['missing_mandatory_columns_list'].items():
        summary_lines.append(f"<li><strong>{tbl}</strong>: {cols}</li>")
    summary_lines.append("</ul>")
    summary_html = "\n".join(summary_lines)

    email_body = f"""
    <html>
    <body>
    <p>Hi All,</p>
    <p>
    Execution of <strong>  Source Ingestion load</strong> in <strong>prod</strong> Failed for <strong>{active_dt}</strong>.
    </p>
    <p>Note: Please check the Oozie Console for Failure logs.</p>
    <p><strong>Summary of missing mandatory columns for all tables:</strong></p>
    {summary_html}
    <p>Thanks &amp; Regards,<br>
    IDP Team.</p>
    </body>
    </html>
    """

    subject = " COLLECTIONS - Missing Mandatory Columns Notification"
    mail_list_value = properties[env].get('mail_list', '')
    recipients = ' '.join([addr.strip() for addr in mail_list_value.split('|') if addr.strip()])
    # recipients = properties[env].get('mail_list', '')
    mail_from = properties[env].get('mail_from', 'idm@allianz.com.au')

    email_content = (
        f"From: {mail_from}\n"
        f"To: {recipients}\n"
        "Content-Type: text/html\n"
        "MIME-Version: 1.0\n"
        f"Subject: {subject}\n"
        "\n"
        f"{email_body}\n"
    )
    print("trigger_notification")
    trigger_notification(email_content, context)
