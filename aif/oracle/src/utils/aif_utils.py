from pyspark.sql.functions import col

from src.utils.df_utils import gen_table_location, log_error, log_info
from src.utils.Storage import AzureStorage


def get_min_max(conn_string, query, properties, hc):
    out = hc.read.jdbc(url=conn_string,
                       table=query, properties=properties).collect()
    return (0 if out[0][0] == None else out[0][0], 0 if out[0][1] == None else out[0][1])


def get_password(in_feed, env_prop, sc):
    pswd = ""
    #hadoop_conf = sc._jsc.hadoopConfiguration()
    storage = AzureStorage.get_storage_instance()
    conf = storage.hadoop_conf
    conf.set("hadoop.security.credential.provider.path", env_prop['credential_file'])
    alias = conf.getPassword(env_prop['db_pwd'])
    pswd = ''.join(list(map(lambda x: x, alias)))
    return pswd


def get_connection_string(in_feed, env_prop):
    conn_string = ""
    if in_feed['flow_type'] == "ora_hv":
        if env_prop.get('truststore_credential_file') is not None:
            conn_string = (f"jdbc:oracle:thin:@{env_prop['db_host']}:{env_prop['port']}"
                           f"/{env_prop['db_name']}:sslConnection=true;")
        else:
            conn_string = f"jdbc:oracle:thin:@{env_prop['db_host']}:{env_prop['port']}/{env_prop['db_name']}"
    return conn_string

def get_truststore_password(in_feed, env_prop, sc):
    storage = AzureStorage.get_storage_instance()
    hadoop_conf = storage.hadoop_conf
    trst_pswd = ""
    #hadoop_conf = sc._jsc.hadoopConfiguration()
    hadoop_conf.set("hadoop.security.credential.provider.path", env_prop['truststore_credential_file'])
    alias = hadoop_conf.getPassword(env_prop['truststore_db_pwd'])
    trst_pswd = ''.join(list(map(lambda x: x, alias)))
    return trst_pswd


def get_schema(in_feed):
    table = in_feed['source_table']
    db_schema = in_feed['source_db']
    if in_feed['flow_type'] == "ora_hv":
        schema = "(SELECT T.column_name as column_name, " \
                 "case when T.data_type = 'VARCHAR2' then 'STRING' " \
                 "when T.data_type = 'NUMBER' AND T.data_scale IS NULL AND T.DATA_PRECISION IS NULL then 'STRING' " \
                 "when T.data_type = 'NUMBER' AND T.DATA_SCALE=0 AND T.DATA_PRECISION=1 THEN 'SMALLINT' " \
                 "when T.data_type = 'NUMBER' then 'DECIMAL(' || to_char(T.data_precision) || ',' || to_char(T.data_scale) || ')' " \
                 "when T.data_type = 'CHAR' then 'STRING' " \
                 "when T.data_type IN ('TIMESTAMP(9)','DATE','TIMESTAMP(6)','CHAR(1)') THEN 'STRING' " \
                 "else T.data_type end as data_type, T.COLUMN_ID as column_id FROM  ALL_TAB_COLUMNS T " \
                 f"WHERE lower(T.TABLE_NAME) in('{table}') " \
                 f"AND lower(T.OWNER) = '{db_schema}' " \
                 "ORDER BY T.TABLE_NAME,T.COLUMN_ID) TT"
    return schema


def get_rdbms_tbl_schema(in_feed, env_prop, hc, sc):
    # db = in_feed['source_db']
    table = in_feed['source_table']

    pswd = get_password(in_feed, env_prop, sc)   
    conn_string = get_connection_string(in_feed, env_prop)    
    schema = get_schema(in_feed)
    log_info(schema)
    if env_prop.get('truststore_credential_file') is not None:
        trst_pswd = get_truststore_password(in_feed, env_prop, sc)
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'],
                      'sslTrustStoreLocation': env_prop['truststore_file_name'], 'sslTrustStorePassword': trst_pswd}
    else:
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver']}
    df = hc.read.jdbc(
        url=conn_string,
        table=schema, properties=properties)
    if in_feed['flow_type'] == "ora_hv":
        df1 = df.orderBy("column_id").select("column_name", "data_type").collect()
    return ','.join(list(map(lambda r: r[0] + '  ' + r[1], df1)))


def get_rdbms_tbl_count(in_feed, env_prop, hc, sc, max_value=None):
    db_schema = in_feed['source_db']
    table = in_feed['source_table']
    pswd = get_password(in_feed, env_prop, sc)
    # conn_string = "jdbc:jtds:sqlserver://{hostname};useNTLMv2=true;domain=corp.aal.au;databaseName={db}".format(
    #     hostname=env_prop['db_host'], db=db)
    conn_string = get_connection_string(in_feed, env_prop)
    if max_value != None:
        #temp_value = in_feed['lake_max_column'].split(',')
        #if len(temp_value) > 1:
        #    in_feed['where_condition'] = "CASE WHEN LENGTH(trim(" + temp_value[1] + ")) = 6 THEN to_date(" + temp_value[
        #        0] + " || ' ' || " + temp_value[1] + ",'YYYYDDD HH24MISS') ELSE to_date(" + temp_value[
        #                                     0] + " || ' ' || '0' || " + temp_value[1] + ",'YYYYDDD HH24MISS') END >"
        if in_feed['load_type'] == 'incremental-scd':
            log_info("SCD condition: " + in_feed['where_condition'].format(max_value=max_value))
            query = '''(select count(*) as cnt from {db_schema}.{table} where {where_condn} ) T'''\
                .format(table=table,db_schema=db_schema,where_condn=in_feed['where_condition'].format(max_value=max_value))
        else:
            query = '''(select count(*) as cnt from {db_schema}.{table} where {where_condn}'{max}' ) T'''.format(
                table=table, db_schema=db_schema, where_condn=in_feed['where_condition'], max=max_value)
    else:
        if env_prop.get("is_intra","no").lower() == "yes":
            query = '''(select count(*) as cnt from {db_schema}.{table} {where_condition_full} ) T'''.format(table=table,db_schema=db_schema,where_condition_full=in_feed['where_condition_full'])
        else:
            query = '''(select count(*) as cnt from {db_schema}.{table}) T'''.format(table=table,db_schema=db_schema)
    log_info(query)
    if env_prop.get('truststore_credential_file') is not None:
        trst_pswd = get_truststore_password(in_feed, env_prop, sc)
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'],
                      'sslTrustStoreLocation': env_prop['truststore_file_name'], 'sslTrustStorePassword': trst_pswd}
    else:
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver']}
    df = hc.read.jdbc(
        url=conn_string,
        table=query, properties=properties)
    return int(df.collect()[0][0])


def get_columns(in_feed):
    table = in_feed['source_table']
    db_schema = in_feed['source_db']
    if in_feed['flow_type'] == "ora_hv":
        table = in_feed['source_table']
        schema = "(SELECT T.column_name as column_name FROM  ALL_TAB_COLUMNS T WHERE T.table_name in('{table}') "\
                 "AND lower(T.OWNER) = '{db_schema}' ORDER BY T.TABLE_NAME,T.COLUMN_ID) TT" \
            .format(table=table,db_schema=db_schema)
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
    df = hc.read.jdbc(
        url=conn_string,
        table=columns, properties=properties)
    df1 = df.select("column_name").collect()
    list_of_columns = list(map(lambda r: r[0], df1))
    return list_of_columns


def get_spark_df_full_load(in_feed, env_prop, hc, sc, schema):
    db_schema = in_feed['source_db']
    table = in_feed['source_table']
    split_by_column = in_feed['split_column']
    pswd = get_password(in_feed, env_prop, sc)
    conn_string = get_connection_string(in_feed, env_prop)

    properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'], 'customSchema': schema}

    if in_feed['no_of_mappers'] == '1':
        query = '''(SELECT * FROM {db_schema}.{table}) T'''.format(table=table, db_schema=db_schema)
        log_info(query)
        df = hc.read.jdbc(url=conn_string,table=query, properties=properties)
    elif str(split_by_column).strip() != '':
        max_query = '''(select min({column}) as min ,max({column}) as max from {db_schema}.{table}) T'''.format(
            column=split_by_column, table=table, db_schema=db_schema)
        log_info(max_query)
        (min_value, max_value) = get_min_max(conn_string, max_query, properties, hc)
        log_info(min_value)
        log_info(max_value)
        if env_prop.get("is_intra","no").lower() == "yes":
            query = '''(SELECT cast({column} as number) as row_num,A.* FROM {db_schema}.{table} A  {where_condition_full} ) T'''.format(
            column=split_by_column, table=table,db_schema=db_schema,where_condition_full=in_feed['where_condition_full'])
            log_info(query)
            df = hc.read.jdbc(
                url=conn_string,
                table=query, numPartitions=in_feed['no_of_mappers'], column='row_num', lowerBound=min_value,
                upperBound=max_value,
                properties=properties)
            df=df.drop('row_num')
        else:
            df = hc.read.jdbc(
                url=conn_string,
                table=table, numPartitions=in_feed['no_of_mappers'], column=split_by_column, lowerBound=min_value,
                upperBound=max_value,
                properties=properties)
    else:
        if env_prop.get("is_intra","no").lower() == "yes":
            max_query = '''(select count(1) as cnt from {db_schema}.{table}  {where_condition_full}  ) T'''.format(table=table,db_schema=db_schema,where_condition_full=in_feed['where_condition_full'])
        else:
            max_query = '''(select count(1) as cnt from {db_schema}.{table}) T'''.format(table=table,db_schema=db_schema)
        log_info(max_query)
        max_value = hc.read.jdbc(url=conn_string,
                                 table=max_query, properties=properties).collect()
        log_info(max_value[0][0])
        if env_prop.get("is_intra","no").lower() == "yes":
            query = '''(SELECT ROW_NUMBER() over(order BY rowid) AS row_num, A.* FROM {db_schema}.{table} A  {where_condition_full} ) T'''.format(
            column=in_feed['partition_deriving_columns'], table=table,db_schema=db_schema,where_condition_full=in_feed['where_condition_full'])
        else:
            query = '''(SELECT ROW_NUMBER() over(order BY rowid) AS row_num, A.* FROM {db_schema}.{table} A) T'''.format(
            column=in_feed['partition_deriving_columns'], table=table,db_schema=db_schema)
        log_info(query)
        if max_value[0][0] != 0:
            upper_bnd = max_value[0][0]
        else:
            upper_bnd = 1
        df_rn = hc.read.jdbc(
            url=conn_string,
            table=query, numPartitions=in_feed['no_of_mappers'], column="row_num", lowerBound=1,
            upperBound=upper_bnd,
            properties=properties)
        df = df_rn.drop("row_num")
    return df



def get_spark_df_incremental_load(in_feed, env_prop, max_value, hc, sc, schema):
    #db = in_feed['db']
    db_schema=in_feed['source_db']
    table = in_feed['source_table']
    split_by_column = in_feed['split_column']
    pswd = get_password(in_feed, env_prop, sc)
    # conn_string = "jdbc:jtds:sqlserver://{hostname};useNTLMv2=true;domain=corp.aal.au;databaseName={db}".format(
    #     hostname=env_prop['db_host'], db=db)
    conn_string = get_connection_string(in_feed, env_prop)

    properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'], 'customSchema': schema}

    #temp_value = in_feed['lake_max_column'].split(',')
    #if len(temp_value) > 1:
    #    in_feed['where_condition'] = "CASE WHEN LENGTH(trim(" + temp_value[1] + ")) = 6 THEN to_date(" + temp_value[
    #        0] + " || ' ' || " + temp_value[1] + ",'YYYYDDD HH24MISS') ELSE to_date(" + temp_value[
    #                                     0] + " || ' ' || '0' || " + temp_value[1] + ",'YYYYDDD HH24MISS') END >"

    if str(split_by_column).strip() != '':
        if in_feed['load_type'] == 'incremental-scd':
            min_max_query = '''(select min({column}) as min,max({column}) as max from {db_schema}.{table} where {whr_cndn}) T'''\
                .format(column=split_by_column, table=table,db_schema=db_schema,whr_cndn=in_feed['where_condition'].format(max_value=max_value))
        else:
            min_max_query = '''(select min({column}) as min,max({column}) as max from {db_schema}.{table} where {whr_cndn} '{max_value}') T''' \
                .format(column=split_by_column, table=table, db_schema=db_schema, whr_cndn=in_feed['where_condition'],max_value=max_value)
        log_info(min_max_query)

        if in_feed['load_type'] == 'incremental-scd':
            query = '''(select * from {db_schema}.{table} where {whr_cndn}) TT'''\
                .format(table=table,db_schema=db_schema,whr_cndn=in_feed['where_condition'].format(max_value=max_value))
        else:
            query = '''(select * from {db_schema}.{table} where {whr_cndn} '{max_value}') TT''' \
                .format(table=table, db_schema=db_schema, whr_cndn=in_feed['where_condition'], max_value=max_value)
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
        if in_feed['load_type'] == 'incremental-scd':
            max_query = '''(select count(1) as cnt from {db_schema}.{table} where {whr_cndn}) T'''.format(
                column=split_by_column, table=table,db_schema=db_schema,whr_cndn=in_feed['where_condition'].format(max_value=max_value))
        else:
            max_query = '''(select count(1) as cnt from {db_schema}.{table} where {whr_cndn}  '{max_value}') T'''.format(
                column=split_by_column, table=table, db_schema=db_schema, whr_cndn=in_feed['where_condition'],max_value=max_value)
        log_info(max_query)
        if in_feed['no_of_mappers'] == '1':
            query = '''(SELECT * FROM {db_schema}.{table} A where {whr_cndn}) TT'''.format(
                table=table, db_schema=db_schema, whr_cndn=in_feed['where_condition'].format(max_value=max_value))
        elif in_feed['load_type'] == 'incremental-scd':
            query = '''(SELECT ROW_NUMBER() over(order BY rowid) AS row_num, A.* FROM {db_schema}.{table} A where {whr_cndn}) TT'''.format(
                table=table,db_schema=db_schema,whr_cndn=in_feed['where_condition'].format(max_value=max_value),
                column=in_feed['partition_deriving_columns'])
        else:
            query = '''(SELECT ROW_NUMBER() over(order BY {column}) AS row_num, A.* FROM {db_schema}.{table} A where {whr_cndn} '{max_value}') TT'''.format(
                table=table, db_schema=db_schema, whr_cndn=in_feed['where_condition'],
                column=in_feed['partition_deriving_columns'], max_value=max_value)
        log_info(query)
        max_value = hc.read.jdbc(url=conn_string,
                                 table=max_query, properties=properties).collect()
        log_info(max_value[0][0])
        if max_value[0][0] != 0:
            upper_bnd = max_value[0][0]
        else:
            upper_bnd = 1
        if in_feed['no_of_mappers'] == '1':
            df= hc.read.jdbc(url=conn_string,table=query, properties=properties)
        else:
            df_rn = hc.read.jdbc(url=conn_string,table=query, numPartitions=in_feed['no_of_mappers'],
                                 column="row_num", lowerBound=1, upperBound=upper_bnd, properties=properties)
            df = df_rn.drop("row_num")
    return df

def get_dlvry_id(in_feed, env_prop, hc, sc, query):
    db_schema = in_feed['source_db']
    table = in_feed['source_table']
    pswd = get_password(in_feed, env_prop, sc)
    log_info("Incremental SCD DLVRY_ID retrieval query:")
    log_info(query)
    if env_prop.get('truststore_credential_file') is not None:
        trst_pswd = get_truststore_password(in_feed, env_prop, sc)
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'],
                      'sslTrustStoreLocation': env_prop['truststore_file_name'], 'sslTrustStorePassword': trst_pswd}
    else:
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver']}
    conn_string = get_connection_string(in_feed, env_prop)
    df = hc.read.jdbc(
        url=conn_string,
        table=query, properties=properties)
    if df.count() == 0:
        log_error("No Delivery ID found for the given load date")
        return None
    else:
        return ','.join([x for x in df])

def get_schema_columns(input_feed, hc,part_columns,db_name,tbl_name):
    
    # Read stage table schema in order to build prelake schema
    partition_columns = part_columns.split(',')
    stage_schema = hc.sql(
        'describe {db}.{tbl}'.format(db=db_name, tbl=tbl_name))
    c_names = list(map(lambda c: '`' + c[0] + '`' if c[0].startswith('_') else c[0],
                  stage_schema.select("col_name").collect()))
    c_dtypes = list(map(lambda c: c[0], stage_schema.select("data_type").collect()))

    # Construct prelake schema - columns and data types
    z_schema=zip(c_names, c_dtypes)
    l_schema=[ col_data_type for col_data_type in z_schema if (col_data_type[0].lower() not in partition_columns and "#" not in col_data_type[0])]
    lake_schema = ','.join(list(map(lambda element: element[0] + " " + element[1], l_schema )))
    log_info("Lake Schema: %s" % lake_schema)
    
    log_info(c_names)
    lake_all_columns=[ col for col in c_names if (col.lower() not in partition_columns and "#" not in col)]
    log_info(lake_all_columns)
    #map(lambda partition_column: lake_all_columns.remove(partition_column), partition_columns)

    return lake_schema,lake_all_columns   


def get_total_insert_update_count(input_feed, hc,aif_meta,insert_dlvry_ids,updated_dlvry_ids,db_name,table_name):
    
    # Read stage table schema in order to build prelake schema  delta_glb_etl_job_ids=aif_meta.glb_etl_job_id.replace("|",",")
    total_count=0
    insert_count=0
    update_count=0
    delta_glb_etl_job_ids = aif_meta.glb_etl_job_id.replace("|", ",")
    query = f''' select
                count(1)  as total_count, 
                sum(case when ( cast(glb_etl_job_id as int) in ({delta_glb_etl_job_ids}) AND cast(dlvry_id as int) in ({insert_dlvry_ids} ) ) then 1 else 0 end ) as insert_count,
                sum(case when ( cast(glb_etl_job_id as int) in ({delta_glb_etl_job_ids}) AND cast(dlvry_id as int) in ({updated_dlvry_ids}) ) then 1 else 0 end ) as update_count 
                from 
                {db_name}.{table_name}'''
    log_info(f"validation count query : {query} ")
    df = hc.sql(query)
    if df.count() != 0:
        total_count=df.collect()[0][0]
        insert_count=df.collect()[0][1]
        update_count=df.collect()[0][2]
        log_info("Total,Insert,Update count as below : ")
        log_info(total_count)
        log_info(insert_count)
        log_info(update_count)
    return total_count,insert_count,update_count


def overwrite_partitions(input_feed, hc, properties, env, aif_meta,df_updated,updated_dlvry_ids,db_name,table_name,partition_column):
    
    # This function will write data in temp partition and then will rename _temp to original partition
    # This will avoid data loss in case of INSERT OVERWRITE approach failure 
    
    status=0
      
    tbl_loc = gen_table_location(db_name, table_name,properties[env])
    partition=partition_column
    table_format=input_feed['lake_storage_type']
    
    #hadoop = hc.sparkContext._jvm.org.apache.hadoop
    jl = hc.sparkContext._jvm.java.lang
    #conf = hadoop.conf.Configuration()
    #fs = hadoop.fs.FileSystem.get(conf)
    storage = AzureStorage.get_storage_instance()
    hadoop = storage.hadoopjvm
    conf = storage.hadoop_conf
    fs = storage.hadoopfs
    #cs = fs.getContentSummary(hadoop.fs.Path(original_dir)) 
    
    for dlvry_id in updated_dlvry_ids.split(','):
        original_dir=tbl_loc + "/" + partition  + "=" + str(dlvry_id)
        log_info("original_dir: %s " % original_dir)
        try:
            log_info("temp_write started")
            df_updated.filter(col(partition) == dlvry_id).write.format(table_format).mode("overwrite").save(original_dir + '_temp')
            log_info("temp_write completed")
            
            log_info("original_delete started")
            fs.delete(hadoop.fs.Path(original_dir), True)
            log_info("original_delete completed")
            
            log_info("temp_rename started")
            fs.rename(hadoop.fs.Path(original_dir + '_temp'), hadoop.fs.Path(original_dir))
            log_info("temp_rename completed")
        except Exception as e:
            log_info("temp_write failed")
            log_info(f"Exception Error : {e} ")
            if fs.exists(hadoop.fs.Path(original_dir + '_temp')) and fs.exists(hadoop.fs.Path(original_dir)):
                fs.delete(hadoop.fs.Path(original_dir + '_temp'), True)
            status=1
        else:
            log_info(f"temp_write success for {original_dir} ")
            
    return status
