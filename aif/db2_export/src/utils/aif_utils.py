import re

from src.utils.df_utils import log_error, log_info
from src.utils.Storage import AzureStorage


def get_password(in_feed, env_prop, sc):
    storage = AzureStorage.get_storage_instance()
    hadoop_conf = storage.hadoop_conf
    pswd = ""
    #hadoop_conf = sc._jsc.hadoopConfiguration()
    hadoop_conf.set("hadoop.security.credential.provider.path", env_prop['credential_file'])
    alias = hadoop_conf.getPassword(env_prop['db_pwd'])
    pswd = ''.join([x for x in alias])
    return pswd


def get_db2_connection_string(in_feed, env_prop):
    db = in_feed['target_db']
    conn_string = ""
    if env_prop.get('truststore_credential_file') is not None:
        conn_string = "jdbc:db2://{hostname}:{port}/{db}:sslConnection=true;".format(hostname=env_prop['db_host'], db=db, port=env_prop['port'])
    else:
        conn_string = "jdbc:db2://{hostname}:{port}/{db}".format(hostname=env_prop['db_host'], db=db, port=env_prop['port'])
    return conn_string
	
	
def get_truststore_password(in_feed, env_prop, sc):
    storage = AzureStorage.get_storage_instance()
    hadoop_conf = storage.hadoop_conf
    trst_pswd = ""
    #hadoop_conf = sc._jsc.hadoopConfiguration()
    hadoop_conf.set("hadoop.security.credential.provider.path", env_prop['truststore_credential_file'])
    alias = hadoop_conf.getPassword(env_prop['truststore_db_pwd'])
    trst_pswd = ''.join([x for x in alias])
    return trst_pswd


def get_rdbms_table_count(in_feed, env_prop, hc, sc, max_value=None):
    # db = in_feed['source_db']
    table = in_feed['target_table']
    pswd = get_password(in_feed, env_prop, sc)
    conn_string = get_db2_connection_string(in_feed, env_prop)
   
    query = f'''(select count(*) as cnt from {table}) as T'''
    log_info(query)
    
    if env_prop.get('truststore_credential_file') is not None:
            trst_pswd = get_truststore_password(in_feed, env_prop, sc)
            properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'], 'sslTrustStoreLocation': env_prop['truststore_file_name'], 'sslTrustStorePassword': trst_pswd }
    else:
        properties = {'user': env_prop['db_user'], 'password': pswd, 'driver': env_prop['driver'] }


    df = hc.read.jdbc(
        url=conn_string,
        table=query, properties=properties)
    return df.collect()[0][0]


def connect_rdbms(in_feed, env_prop, sc, hc):
    conn_string = get_db2_connection_string(in_feed, env_prop)
    pswd = get_password(in_feed, env_prop, sc)
    trst_pswd = get_truststore_password(in_feed, env_prop, sc)

    # Create a connection using java.sql driver manager o
    java_properties = hc._sc._jvm.java.util.Properties()
    java_properties.setProperty("user", env_prop['db_user'])
    java_properties.setProperty("password", pswd)
    java_properties.setProperty("sslTrustStoreLocation", env_prop['truststore_file_name'])
    java_properties.setProperty("sslTrustStorePassword", trst_pswd)
    java_properties.setProperty("driver", env_prop['driver'])

    try:
        jvm = hc._sc._jvm
        jvm.java.lang.Class.forName(env_prop['driver'], True,
                                    jvm.java.lang.Thread.currentThread().getContextClassLoader())
        # Access Java classes via JVM
        conn = jvm.java.sql.DriverManager.getConnection(conn_string, java_properties)
        return conn
    except Exception as e:
        log_error(f"Error while connecting to DB2: {str(e)}")
        raise


def drop_rdbms_tbl(in_feed, env_prop, sc, hc):
    
    table_name = in_feed['target_table']
    conn = connect_rdbms(in_feed, env_prop, sc, hc)
    stmt = conn.createStatement()
    try:
        stmt.execute(f"DROP TABLE {table_name} IF EXISTS")
        log_info(f"'{table_name}' is dropped successfully")
    except Exception as e:
        log_error(f"Error dropping table: {str(e)}")
        
    stmt.close()
    conn.close()


def drop_rdbms_stg_tbl(in_feed, env_prop, sc, hc):
    
    table_name = in_feed['target_table']
    conn = connect_rdbms(in_feed, env_prop, sc, hc)
    stmt = conn.createStatement()
    try:
        stmt.execute(f"DROP TABLE {table_name}_stg IF EXISTS")
        log_info(f"'{table_name}_stg' is dropped successfully")
    except Exception as e:
        log_error(f"Error dropping table: {str(e)}")
        
    stmt.close()
    conn.close()


def truncate_rdbms_tbl(in_feed, env_prop, sc, hc):
    
    table_name = in_feed['target_table']
    conn = connect_rdbms(in_feed, env_prop, sc, hc)
    stmt = conn.createStatement()
    try:
        stmt.execute(f"TRUNCATE TABLE {table_name} IMMEDIATE")
        log_info(f"'{table_name}' is truncated successfully")
    except Exception as e:
        log_error(f"Error truncating table: {str(e)}")
        
    stmt.close()
    conn.close()


def is_rdbms_tbl_exists(in_feed, env_prop, sc, hc):
    db_name, table_name = in_feed['target_table'].strip().split(".")
    conn = connect_rdbms(in_feed, env_prop, sc, hc)
    stmt = conn.createStatement()

    query = f""" SELECT TABNAME
                FROM SYSCAT.TABLES
                WHERE TABNAME = '{table_name.upper()}' AND TABSCHEMA = '{db_name.upper()}'
            """
    log_info(query)
    result_set = stmt.executeQuery(query)
    response = result_set.next()

    stmt.close()
    conn.close()

    return response

def lowercase_dict_keys_values(input_dict):
    # Use dictionary comprehension to create a new dictionary with lowercase keys and values
    return {str(key).lower(): str(value).lower() for key, value in input_dict.items()}

def compare_rdbms_hive_tbl_cols(df, json_obj):
    cols_list = json_obj['columns_list']
    cols_list = [(re.sub(r'\s+', ' ', coll)).strip() for coll in cols_list ]
    cols_dict = {colm.split(" ")[0]:colm.split(" ")[1]  for colm in cols_list}

    for coll, dtype in cols_dict.items():
        if dtype.upper().startswith('VARCHAR'):
            cols_dict[coll] = 'string'

    rdbms_cols = lowercase_dict_keys_values(cols_dict)
    hive_cols = lowercase_dict_keys_values(dict(df.dtypes))

    
    if rdbms_cols == hive_cols:
        log_info("Columns and data types are matched in hive and rdbms")
        return True
    else:
        log_error(f"DB2  Table cols: {rdbms_cols}")
        log_error(f"Hive Table cols: {hive_cols}")
        return False
    

def create_rdbms_tbl(in_feed, env_prop, sc, hc, json_obj):

    conn = connect_rdbms(in_feed, env_prop, sc, hc)
    stmt = conn.createStatement()

    table_name = in_feed['target_table']
    columns_list = list(json_obj['columns_list'])
    primary_key_col  = json_obj['primary_key']
    not_null_cols = json_obj['not_null_cols']
 
    # Adding the not null condition
    if len(not_null_cols) != 0:
        for not_null_col in not_null_cols:
            columns_list = [f"{s} NOT NULL" if not_null_col.strip().upper() == s.split(" ")[0].strip().upper() else s for s in columns_list]

    # Adding primary key to column
    if primary_key_col != None and primary_key_col != "":
        columns_list.append(f"PRIMARY KEY ({primary_key_col.upper()})")

    # Generate sql syntax to create table
    create_table_sql = f"""
        CREATE TABLE {table_name} ({', '.join(columns_list)})
        """
    
    log_info(create_table_sql)
    stmt.execute(create_table_sql)

    stmt.close()
    conn.close()
    log_info(f"{table_name} table is created successfully in rdbms")


def create_rdbms_stg_tbl(in_feed, env_prop, sc, hc, json_obj):

    conn = connect_rdbms(in_feed, env_prop, sc, hc)
    stmt = conn.createStatement()

    table_name = in_feed['target_table']
    columns_list = list(json_obj['columns_list'])
    primary_key_col  = json_obj['primary_key']
    not_null_cols = json_obj['not_null_cols']
 
    # Adding the not null condition
    if len(not_null_cols) != 0:
        for not_null_col in not_null_cols:
            columns_list = [f"{s} NOT NULL" if not_null_col.strip().upper() == s.split(" ")[0].strip().upper() else s for s in columns_list]

    # Adding primary key to column
    if primary_key_col != None and primary_key_col != "":
        columns_list.append(f"PRIMARY KEY ({primary_key_col.upper()})")

    # Generate sql syntax to create table
    create_table_sql = f"""
        CREATE TABLE {table_name}_stg ({', '.join(columns_list)})
        """
    
    log_info(create_table_sql)
    stmt.execute(create_table_sql)

    stmt.close()
    conn.close()
    log_info(f"{table_name}_stg table is created successfully in rdbms")


def create_rdbms_tbl_index(in_feed, env_prop, sc, hc, json_obj):
    table_name = in_feed['target_table']
    index_cols = json_obj['index_cols']

    # Create the index
    if index_cols != None:
        index_cols = [col.strip() for col in index_cols if col.strip() != '']
        if len(index_cols) != 0:
            conn = connect_rdbms(in_feed, env_prop, sc, hc)
            stmt = conn.createStatement()
            create_index_query = f"CREATE INDEX idx_column ON {table_name} ({', '.join(index_cols)})"
            log_info(create_index_query)
            stmt.execute(create_index_query)
            stmt.close()
            conn.close()


def grant_rdbms_tbl_permissions(in_feed, env_prop, sc, hc, json_obj):
    conn = connect_rdbms(in_feed, env_prop, sc, hc)
    stmt = conn.createStatement()
    table_name = in_feed['target_table']
    access_groups = json_obj['access_groups']

    # Grant the access to groups
    if access_groups is not None and len(access_groups) != 0:
        for group in access_groups:
            if group != '':
                #grant_permissions_sql = f"GRANT SELECT, INSERT, UPDATE, DELETE ON {table_name} TO  {group}"
                grant_permissions_sql = f"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE {table_name} TO {group}"
                log_info(grant_permissions_sql)
                stmt.execute(grant_permissions_sql)

    stmt.close()
    conn.close()

def grant_rdbms_stg_tbl_permissions(in_feed, env_prop, sc, hc, json_obj):
    conn = connect_rdbms(in_feed, env_prop, sc, hc)
    stmt = conn.createStatement()
    table_name = in_feed['target_table']
    access_groups = json_obj['access_groups']

    # Grant the access to groups
    if access_groups is not None and len(access_groups) != 0:
        for group in access_groups:
            if group != '':
                grant_permissions_sql = f"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE {table_name}_stg TO {group}"
                log_info(grant_permissions_sql)
                stmt.execute(grant_permissions_sql)

    stmt.close()
    conn.close()

def merge_into_rdbms(in_feed, env_prop, sc, hc, df, json_obj):
    table_name = in_feed['target_table']
    cols_list = json_obj['columns_list']
    primary_key_col  = json_obj['primary_key']
    cols_list = [(re.sub(r'\s+', ' ', coll)).strip().lower().split(" ")[0] for coll in cols_list ]
    expt_pk = [coll for coll in cols_list if coll != primary_key_col.lower()]

    update_cols = ', \n'.join([f"T.{coll} = S.{coll}" for coll in expt_pk])
    insrt_cols  = ', \n'.join([f"S.{coll}" for coll in cols_list])

    merge_query = f"""
        MERGE INTO {table_name} as T 
        using {table_name}_stg as S
        on T.{primary_key_col} = S.{primary_key_col}
        WHEN MATCHED THEN 
            UPDATE SET 
                {update_cols}
        WHEN NOT MATCHED THEN
            INSERT ({', '.join(cols_list)}) 
            VALUES ({insrt_cols})
    """

    log_info(merge_query)
    return merge_query
  

def spark_to_rdbms_full_load(in_feed, env_prop, hc, sc, df, json_obj):
    """
    Load full data into RDBMS tables.

    Steps:
    1. Check if the target table exists.
       - If the table exists, drop and recreate it, then load the data.
       - If the table does not exist, create it and load the data.
    """
    try:
        # Extract necessary information from input feed and environment properties
        table = in_feed['target_table']
        pswd = get_password(in_feed, env_prop, sc)
        conn_string = get_db2_connection_string(in_feed, env_prop)
        
        # Prepare connection properties based on truststore credentials
        if env_prop.get('truststore_credential_file') is not None:
            trst_pswd = get_truststore_password(in_feed, env_prop, sc)
            properties = {
                'user': env_prop['db_user'],
                'password': pswd,
                'driver': env_prop['driver'],
                'sslTrustStoreLocation': env_prop['truststore_file_name'],
                'sslTrustStorePassword': trst_pswd
            }
        else:
            properties = {
                'user': env_prop['db_user'],
                'password': pswd,
                'driver': env_prop['driver']
            }

        # If table exists, it will overwrite / drop&create from input_feed instruction. If table doesn't exist, it will create in else condition.
        if is_rdbms_tbl_exists(in_feed, env_prop, sc, hc):

            log_info(f"Truncate value: {in_feed.get('is_truncate','N').upper()}")

            #if is_truncate is Y, then table will be truncated, Else, it will drop and recreate table.
            if in_feed.get("is_truncate",'N').upper() == 'Y':
                truncate_rdbms_tbl(in_feed, env_prop, sc, hc)

            else:
                # Drop the existing table and create 
                drop_rdbms_tbl(in_feed, env_prop, sc, hc)
                create_rdbms_tbl(in_feed, env_prop, sc, hc, json_obj)
        else:
            create_rdbms_tbl(in_feed, env_prop, sc, hc, json_obj)

        # Grant necessary permissions
        grant_rdbms_tbl_permissions(in_feed, env_prop, sc, hc, json_obj)
        create_rdbms_tbl_index(in_feed, env_prop, sc, hc, json_obj)

        # Prepare columns list for selection
        cols_list = [(re.sub(r'\s+', ' ', coll)).strip().split(" ")[0] for coll in json_obj['columns_list']]

        # Write DataFrame to the target table
        df.select(cols_list).write.jdbc(
            url=conn_string,
            table=table,
            mode='append',
            properties=properties
        )

        log_info(f"Data is loaded successfully into {table} rdbms table for Full Load")

        # Return success status
        return True

    except Exception as e:
        # Return exception message in case of failure
        return str(e)


def spark_to_rdbms_incremental_load(in_feed, env_prop, hc, sc, df, json_obj):
    """
    Load incremental data into RDBMS using merge query.

    Steps:
    1. Check if the target table exists.
    2. If the table exists, compare columns and data types.
       - If columns match, merge data into the final table using a staging table.
       - If columns do not match, log an error.
    3. If the table does not exist, log an error.
    """
    try:
        # Extract necessary information from input feed and environment properties
        table = in_feed['target_table']
        pswd = get_password(in_feed, env_prop, sc)
        conn_string = get_db2_connection_string(in_feed, env_prop)
        
        # Prepare connection properties based on truststore credentials
        if env_prop.get('truststore_credential_file') is not None:
            trst_pswd = get_truststore_password(in_feed, env_prop, sc)
            properties = {
                'user': env_prop['db_user'],
                'password': pswd,
                'driver': env_prop['driver'],
                'sslTrustStoreLocation': env_prop['truststore_file_name'],
                'sslTrustStorePassword': trst_pswd
            }
        else:
            properties = {
                'user': env_prop['db_user'],
                'password': pswd,
                'driver': env_prop['driver']
            }

        # Check if the target table exists in the RDBMS
        exists = is_rdbms_tbl_exists(in_feed, env_prop, sc, hc)

        # Handle table existence
        if exists:
            # Compare RDBMS and Hive table columns
            if compare_rdbms_hive_tbl_cols(df, json_obj):

                # Drop, create, and grant permissions on the staging table
                drop_rdbms_stg_tbl(in_feed, env_prop, sc, hc)
                create_rdbms_stg_tbl(in_feed, env_prop, sc, hc, json_obj)
                grant_rdbms_stg_tbl_permissions(in_feed, env_prop, sc, hc, json_obj)

                # Prepare columns list for selection
                cols_list = [(re.sub(r'\s+', ' ', coll)).strip().split(" ")[0] for coll in json_obj['columns_list']]

                # Write DataFrame to the staging table
                df.select(cols_list).coalesce(1).write.jdbc(
                    url=conn_string,
                    table=f"{table}_stg",
                    mode='append',
                    properties=properties
                )

                # Connect to RDBMS and execute merge query
                conn = connect_rdbms(in_feed, env_prop, sc, hc)
                stmt = conn.createStatement()
                merge_query = merge_into_rdbms(in_feed, env_prop, sc, hc, df, json_obj)
                stmt.execute(merge_query)
                stmt.close()
                conn.close()
                log_info(f"Data is inserted and updated successfully into {table} rdbms table for Incremental Load")
            else:
                log_error(f"ERROR: {table} table columns are not matched")
                return f"{table} columns do not match the Hive dataframe; nothing was merged"
        else:
            log_error(f"ERROR: {table} table not found in DB2 database.")
            return f"{table} not found in DB2; the incremental path does not create it"
        
        # Return success status
        return True

    except Exception as e:
        # Return exception message in case of failure
        return str(e)