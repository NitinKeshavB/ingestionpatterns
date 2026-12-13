from src.utils.Storage import AzureStorage
from src.utils.df_utils import run_cmd, log_error, log_info, log_warn, get_table_location, drop_table
from py4j.java_gateway import java_import
import json as _json


def get_min_max(conn_string, query, properties, hc):
    out = hc.read.jdbc(url=conn_string,
                       table=query, properties=properties).collect()
    return (0 if out[0][0] == None else out[0][0], 0 if out[0][1] == None else out[0][1])


def get_password(in_feed, env_prop, sc, key_file, key_value):
    storage = AzureStorage.get_storage_instance()
    hadoop_conf = storage.hadoop_conf
    pswd = ""
    # hadoop_conf = sc._jsc.hadoopConfiguration()
    hadoop_conf.set("hadoop.security.credential.provider.path", key_file)
    alias = hadoop_conf.getPassword(key_value)
    pswd = ''.join(list(map(lambda x: x, alias)))
    return pswd


def get_truststore_password(in_feed, env_prop, sc):
    storage = AzureStorage.get_storage_instance()
    hadoop_conf = storage.hadoop_conf
    trst_pswd = ""
    # hadoop_conf = sc._jsc.hadoopConfiguration()
    hadoop_conf.set("hadoop.security.credential.provider.path", env_prop['truststore_credential_file'])
    alias = hadoop_conf.getPassword(env_prop['truststore_db_pwd'])
    trst_pswd = ''.join(list(map(lambda x: x, alias)))
    return trst_pswd


def get_connection_string(in_feed, env_prop):
    db = in_feed['source_db']
    conn_string = ""
    if env_prop.get('truststore_credential_file') is not None:
        conn_string = "jdbc:postgresql://{hostname}:{port}/{db}?sslmode=require".format(hostname=env_prop['db_host'], db=db,
                                                                        port=env_prop['port'])
    else:
        conn_string = "jdbc:postgresql://{hostname}:{port}/{db}?sslmode=require".format(hostname=env_prop['db_host'],
                                                                                        port=env_prop['port'], db=db)
    return conn_string


def get_schema(in_feed):
    table = in_feed['source_table']
    lists_of_schema_table = table.split(".")

    # PostgreSQL information_schema stores unquoted identifiers in lowercase
    schema = lists_of_schema_table[0].lower()
    table = lists_of_schema_table[1].lower()
    schema = "(SELECT TT.column_name as column_name,case when lower(TT.udt_name) in ('timestamp', 'timestmp', 'timestamp without time zone', 'timestamp with time zone', 'timestampz') then 'String' when lower(TT.udt_name) in ('bool', 'boolean') then 'BOOLEAN' when lower(TT.udt_name) in ('date') then 'DATE' when lower(TT.udt_name) in ('bit', 'bit varing', 'bytea') then 'BINARY' when lower(TT.udt_name) in ('int8', 'bigserial', 'serial', 'bigint') then 'BIGINT' when lower(TT.udt_name) in ('numeric') then 'DECIMAL' when lower(TT.udt_name) in ('int4', 'int2', 'smallserial', 'smallint', 'int', 'integer') then 'INTEGER' when lower(TT.udt_name) in ('float4', 'float8', 'real', 'double', 'double precision') then 'DOUBLE' else 'String' end as data_type from information_schema.columns as TT where TT.table_name='{table}' AND TT.table_schema='{schema}') as T".format(
        table=table, schema=schema)
    return schema


def get_rdbms_tbl_schema(in_feed, env_prop, hc, sc):
    # db = in_feed['source_db']
    table = in_feed['source_table']

    # conn_string = "jdbc:jtds:sqlserver://{hostname};useNTLMv2=true;domain=corp.aal.au;databaseName={db}".format(
    #     hostname=env_prop['db_host'], db=db)
    conn_string = get_connection_string(in_feed, env_prop)
    # schema = "( SELECT C.name as column_name, case when p.name in ('decimal','money','date','datetime', 'text','nchar', 'ntext', 'binary', 'image', 'varbinary','char','bit','varchar', 'datetime2','time' ) then 'String' when p.name in ('numeric') then 'Decimal(18, 2)' else p.name  end as data_type, column_id   FROM  sys.objects AS T JOIN sys.columns AS C ON T.object_id = C.object_id JOIN sys.types AS P ON C.system_type_id = P.system_type_id WHERE  T.type_desc = 'USER_TABLE' and T.name in('{table}')) as TT " \
    #     .format(table=table)
    schema = get_schema(in_feed)
    log_info(schema)
    if env_prop.get('truststore_credential_file') is not None:
        pswd = get_password(in_feed, env_prop, sc, env_prop['credential_file'], env_prop['db_pwd'])
        trst_pswd = get_password(in_feed, env_prop, sc, env_prop['truststore_credential_file'],
                                 env_prop['truststore_db_pwd'])
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'],
                      'sslTrustStoreLocation': env_prop['truststore_file_name'], 'sslTrustStorePassword': trst_pswd,
                      'ssl': 'true', 'sslmode': 'require'}
    else:
        iam_token = get_iam_token(in_feed, env_prop, sc)
        properties = {'user': env_prop['db_user'], 'password': iam_token, 'driver': env_prop['driver'], 'ssl': 'true',
                      'sslmode': 'require'}
    df = hc.read.jdbc(
        url=conn_string,
        table=schema, properties=properties)
    df1 = df.select("column_name", "data_type").collect()
    return ','.join(list(map(lambda r: r[0] + '  ' + r[1], df1)))


def get_rdbms_tbl_count(in_feed, env_prop, hc, sc, max_value=None):
    # db = in_feed['source_db']
    table = in_feed['source_table']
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
        pswd = get_password(in_feed, env_prop, sc, env_prop['credential_file'], env_prop['db_pwd'])
        trst_pswd = get_password(in_feed, env_prop, sc, env_prop['truststore_credential_file'],
                                 env_prop['truststore_db_pwd'])
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'],
                      'sslTrustStoreLocation': env_prop['truststore_file_name'], 'sslTrustStorePassword': trst_pswd, 'ssl': 'true',
                      'sslmode': 'require'}
    else:
        iam_token = get_iam_token(in_feed, env_prop, sc)
        properties = {'user': env_prop['db_user'], 'password': iam_token, 'driver': env_prop['driver'], 'ssl': 'true',
                      'sslmode': 'require'}
    df = hc.read.jdbc(
        url=conn_string,
        table=query, properties=properties)
    return df.collect()[0][0]


def get_columns(in_feed):
    table = in_feed['source_table']
    temp_list = table.split(".")
    # PostgreSQL information_schema stores unquoted identifiers in lowercase
    schema_name = temp_list[0].lower()
    table_name = temp_list[1].lower()
    schema = "(SELECT TT.column_name as column_name FROM information_schema.columns as TT WHERE TT.table_name='{table}' AND TT.table_schema='{schema}' ORDER BY TT.ordinal_position)  as T".format(
        table=table_name, schema=schema_name)
    return schema


def get_rdbms_tbl_columns(in_feed, env_prop, hc, sc):
    conn_string = get_connection_string(in_feed, env_prop)
    columns = get_columns(in_feed)
    # print schema
    if env_prop.get('truststore_credential_file') is not None:
        pswd = get_password(in_feed, env_prop, sc, env_prop['credential_file'], env_prop['db_pwd'])
        trst_pswd = get_password(in_feed, env_prop, sc, env_prop['truststore_credential_file'],
                                 env_prop['truststore_db_pwd'])
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'],
                      'sslTrustStoreLocation': env_prop['truststore_file_name'], 'sslTrustStorePassword': trst_pswd,
                      'ssl': 'true', 'sslmode': 'require'}
    else:
        iam_token = get_iam_token(in_feed, env_prop, sc)
        properties = {'user': env_prop['db_user'], 'password': iam_token, 'driver': env_prop['driver'], 'ssl': 'true',
                      'sslmode': 'require'}
    df = hc.read.jdbc(
        url=conn_string,
        table=columns, properties=properties)
    df1 = df.select("column_name").collect()
    print("Schema retrieved successfully")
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


def get_spark_df_full_load(in_feed, env_prop, hc, sc, schema):
    # db = in_feed['source_db']
    table = in_feed['source_table']
    split_by_column = in_feed['split_column']
    # conn_string = "jdbc:jtds:sqlserver://{hostname};useNTLMv2=true;domain=corp.aal.au;databaseName={db}".format(
    #     hostname=env_prop['db_host'], db=db)
    conn_string = get_connection_string(in_feed, env_prop)

    if env_prop.get('truststore_credential_file') is not None:
        pswd = get_password(in_feed, env_prop, sc, env_prop['credential_file'], env_prop['db_pwd'])
        trst_pswd = get_truststore_password(in_feed, env_prop, sc)
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'],
                      'customSchema': schema, 'sslTrustStoreLocation': env_prop['truststore_file_name'],
                      'sslTrustStorePassword': trst_pswd, 'ssl': 'true',
                      'sslmode': 'require'}
    else:
        iam_token = get_iam_token(in_feed, env_prop, sc)
        properties = {'user': env_prop['db_user'], 'password': iam_token, 'driver': env_prop['driver'], 'ssl': 'true',
                      'sslmode': 'require'}
    if in_feed['where_condition'] != '':
        whr_cndn = in_feed['where_condition']
    else:
        whr_cndn = "1=1"
    if str(split_by_column).strip() != '':
        query = '''(select min({column}) as min ,max({column}) as max from {table} where {whr_cndn}) as T'''.format(
            column=split_by_column, table=table, whr_cndn=whr_cndn)
        log_info(query)

        (min_value, max_value) = get_min_max(conn_string, query, properties, hc)
        df = hc.read.jdbc(
            url=conn_string,
            table=table, numPartitions=in_feed['no_of_mappers'], column=split_by_column, lowerBound=min_value,
            upperBound=max_value,
            properties=properties)
    else:
        max_query = '''(select count(1) as cnt from {table} where {whr_cndn}) as T'''.format(table=table,
                                                                                             whr_cndn=whr_cndn)
        log_info(max_query)
        max_value = hc.read.jdbc(url=conn_string,
                                 table=max_query, properties=properties).collect()
        log_info(max_value[0][0])

        is_column_list_string_flag = 0
        if in_feed.get('is_col_has_special_char', 'N') == 'Y':
            col_list_string = handle_rdbms_tbl_col_with_specialchar(in_feed, env_prop, hc, sc,
                                                                    is_column_list_string_flag)
            query = '''(SELECT ROW_NUMBER() over(order BY {column}) AS row_num, {column_names} FROM {table} where {whr_cndn}) as T''' \
                .format(column_names=col_list_string, column=in_feed['partition_deriving_columns'], table=table,
                        whr_cndn=whr_cndn)
        else:
            query = '''(SELECT ROW_NUMBER() over(order BY {column}) AS row_num, A.* FROM {table} A where {whr_cndn}) as T'''.format(
                column=in_feed['partition_deriving_columns'], table=table, whr_cndn=whr_cndn)
        log_info(query)
        if max_value[0][0] != 0:
            upper_bnd = max_value[0][0]
        else:
            upper_bnd = 1
        df = hc.read.jdbc(
            url=conn_string,
            table=query, numPartitions=in_feed['no_of_mappers'], column="row_num", lowerBound=1,
            upperBound=upper_bnd,
            properties=properties)
    return df


def get_spark_df_incremental_load(in_feed, env_prop, max_value, hc, sc, schema):
    db = in_feed['source_db']
    table = in_feed['source_table']
    split_by_column = in_feed['split_column']
    # conn_string = "jdbc:jtds:sqlserver://{hostname};useNTLMv2=true;domain=corp.aal.au;databaseName={db}".format(
    #     hostname=env_prop['db_host'], db=db)
    conn_string = get_connection_string(in_feed, env_prop)

    if env_prop.get('truststore_credential_file') is not None:
        pswd = get_password(in_feed, env_prop, sc, env_prop['credential_file'], env_prop['db_pwd'])
        trst_pswd = get_password(in_feed, env_prop, sc, env_prop['truststore_credential_file'],
                                 env_prop['truststore_db_pwd'])
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'],
                      'customSchema': schema, 'sslTrustStoreLocation': env_prop['truststore_file_name'],
                      'sslTrustStorePassword': trst_pswd, 'ssl': 'true',
                      'sslmode': 'require'}
    else:
        iam_token = get_iam_token(in_feed, env_prop, sc)
        properties = {'user': env_prop['db_user'], 'password': iam_token, 'driver': env_prop['driver'], 'ssl': 'true',
                      'sslmode': 'require'}
    partition_delimter = in_feed.get('partition_delimter', ',')
    temp_value = in_feed['lake_max_column'].split(partition_delimter)
    if len(temp_value) > 1:
        in_feed['where_condition'] = "CASE WHEN LENGTH(trim(" + temp_value[1] + ")) = 6 THEN to_date(" + temp_value[
            0] + " || ' ' || " + temp_value[1] + ",'YYYYDDD HH24MISS') ELSE to_date(" + temp_value[
                                         0] + " || ' ' || '0' || " + temp_value[1] + ",'YYYYDDD HH24MISS') END >"

    if str(split_by_column).strip() != '':
        min_max_query = '''(select min({column}) as min,max({column}) as max from {table} where {whr_cndn}  '{max_value}') as T'''.format(
            column=split_by_column, table=table, whr_cndn=in_feed['where_condition'], max_value=max_value)
        log_info(min_max_query)

        query = '''(select * from {table} where {whr_cndn} '{max_value}') as TT'''.format(table=table,
                                                                                          whr_cndn=in_feed[
                                                                                              'where_condition'],
                                                                                          max_value=max_value)
        log_info(query)
        (min_value, max_value) = get_min_max(conn_string, min_max_query, properties, hc)

        log_info(min_value)

        log_info(max_value)
        df = hc.read.jdbc(
            url=conn_string,
            table=query, numPartitions=in_feed['no_of_mappers'], column=split_by_column, lowerBound=min_value,
            upperBound=max_value,
            properties=properties)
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
        max_value = hc.read.jdbc(url=conn_string,
                                 table=max_query, properties=properties).collect()
        log_info(max_value[0][0])
        if max_value[0][0] != 0:
            upper_bnd = max_value[0][0]
        else:
            upper_bnd = 1
        df = hc.read.jdbc(
            url=conn_string,
            table=query, numPartitions=in_feed['no_of_mappers'], column="row_num", lowerBound=1,
            upperBound=upper_bnd,
            properties=properties)
    return df


def get_assume_creds(in_feed, env_prop, sc):
    """
    Assume IAM role using Java AWS SDK (available in Cloudera).

    Args:
        spark_session: SparkSession
        role_arn: ARN of the IAM role to assume
        session_name: Name for the role session

    Returns:
        Dictionary containing temporary credentials
    """
    jvm = sc._jvm

    if env_prop.get('json_cred_file') is not None:
        # ── JSON credential mode ──────────────────────────────────────────────
        # Single JCEKS file; the alias value is a JSON string containing all creds.
        raw_json = get_password(in_feed, env_prop, sc,
                                env_prop['json_cred_file'],
                                env_prop['json_cred_key'])
        json_creds = _json.loads(raw_json)
        access_key_id = json_creds['keyID']
        secret_key    = json_creds['accessKey']
    else:
        # ── Legacy credential mode ────────────────────────────────────────────
        # Two separate JCEKS files: one for the access key, one for the secret key.
        access_key_id = get_password(in_feed, env_prop, sc,
                                     env_prop['accesskey_file'],
                                     env_prop['access_key'])
        secret_key    = get_password(in_feed, env_prop, sc,
                                     env_prop['secretkey_file'],
                                     env_prop['secret_key'])

    jvm.java.lang.System.setProperty("aws.accessKeyId", access_key_id)
    jvm.java.lang.System.setProperty("aws.secretKey",   secret_key)

    try:
        # Create STS client using default credentials provider chain
        sts_client = jvm.com.amazonaws.services.securitytoken.AWSSecurityTokenServiceClientBuilder.standard().withRegion(
            env_prop['region']).build()
        # Create AssumeRole request
        assume_role_request = jvm.com.amazonaws.services.securitytoken.model.AssumeRoleRequest().withRoleArn(
            env_prop['role_arn']).withRoleSessionName(env_prop['session_name'])
        # Assume role
        assume_role_result = sts_client.assumeRole(assume_role_request)
        credentials = assume_role_result.getCredentials()

        return {
            "AccessKeyId": credentials.getAccessKeyId(),
            "SecretAccessKey": credentials.getSecretAccessKey(),
            "SessionToken": credentials.getSessionToken()
        }
    except Exception as e:
        print(f"Error assuming role: {str(e)}")
        raise


def get_iam_token(in_feed, env_prop, sc):
    """
    Generate RDS IAM authentication token using Java AWS SDK.
    """

    jvm = sc._jvm

    # Import AWS SDK classes
    java_import(jvm, "com.amazonaws.auth.*")
    java_import(jvm, "com.amazonaws.services.rds.auth.*")

    credentials = get_assume_creds(in_feed, env_prop, sc)

    try:
        # Create credentials provider
        if credentials:
            aws_credentials = jvm.BasicSessionCredentials(
                credentials["AccessKeyId"],
                credentials["SecretAccessKey"],
                credentials["SessionToken"]
            )
            credentials_provider = jvm.AWSStaticCredentialsProvider(aws_credentials)
        else:
            credentials_provider = jvm.DefaultAWSCredentialsProviderChain.getInstance()

        # Generate token
        token_generator = jvm.RdsIamAuthTokenGenerator.builder() \
            .credentials(credentials_provider) \
            .region(env_prop['region']) \
            .build()

        token = token_generator.getAuthToken(
            jvm.GetIamAuthTokenRequest.builder()
            .hostname(env_prop['db_host'])
            .port(int(env_prop['port']))
            .userName(env_prop['db_user'])
            .build()
        )

        return token
    except Exception as e:
        print(f"Error generating token: {str(e)}")
        raise