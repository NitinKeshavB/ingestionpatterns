from pyspark.sql.functions import *
from pyspark.sql.types import StringType

from src.utils.aif_utils import (
    get_schema_columns,
    get_total_insert_update_count,
    overwrite_partitions,
)
from src.utils.df_utils import (
    drop_table,
    gen_table_location,
    log_error,
    log_info,
    log_warn,
    partition_udf,
)

#####################################################
#File Name: aif_lake_work.py
#Type: Pyspark
#Purpose: To dump data from stage table to lake layer - full/incremental
#Created: 06/07/2018
#Last Updated: 25/10/2019
#Author: Infosys
#####################################################

def stage_lake(input_feed, hc, properties, env, aif_meta, col_list=''):
    """
        Method: stage_lake
        Purpose: To dump data from stage to lake layer - full/incremental
        Arguments: Command line arguments
                :param env : "dev" "QA" "uat" "prod"
                :param input feed: the nth row of input feed list
                :param properties: project specific configuration files from conf/wc_connection.yaml
                :param hc: hive context
                :param sc: spark context
                :param aif_meta: Audit details that needs to be logged
                :param col_list: File ingestion attributes and data type details
    """
    return_code = 1
    if input_feed['load_type'] == 'full':
        return_code = stage_lake_full(input_feed, hc, properties, env, aif_meta, col_list)
    elif input_feed['load_type'] == 'incremental':
        return_code = stage_lake_incremental(input_feed, hc, properties, env, aif_meta)
    elif input_feed['load_type'] == 'incremental-scd':
        return_code = stage_lake_incremental(input_feed, hc, properties, env, aif_meta)
    return return_code


# lake_partitions	partition_deriving_columns 	lake_partition_logic
# src_ts	extract_prd_id	yyyymmdd|yyyy-mm

def stage_lake_full(input_feed, hc, properties, env, aif_meta, col_list):
    """
        Method: stage_lake_full
        Purpose: To dump data from stage to lake layer
        Arguments: Command line arguments
                :param env : "dev" "QA" "uat" "prod"
                :param input feed: the nth row of input feed list
                :param properties: project specific configuration files from conf/wc_connection.yaml
                :param hc: hive context
                :param aif_meta: Audit details that needs to be logged
                :param col_list: File ingestion attributes and data type details
    """
    return_code = 1
    if input_feed['ingestion_type'] == 'table-based' and input_feed['destination_type'] == 'hive-table':
        if input_feed['target_db'] != '':
            try:
                # Read stage table schema in order to build lake schema
                stage_schema = hc.sql(
                    f"describe {input_feed['target_db']}.{input_feed['target_table']}")
                c_names = [f"`{c[0]}`" if c[0].startswith('_') else c[0]
                           for c in stage_schema.select("col_name").collect()]
                c_dtypes = [c[0] for c in stage_schema.select("data_type").collect()]

                # Construct lake schema - columns and data types
                lake_schema = ','.join([f"{element[0]} {element[1]}"
                                        for element in zip(c_names, c_dtypes)])
                log_info(f"Lake Schema: {lake_schema}")
                # Get lake table location from connection.yaml file .
                lak_tbl_loc = gen_table_location(input_feed['lake_db'], input_feed['target_table'], properties[env])

                # Drop existing table and data.
                drop_table(input_feed['lake_db'], input_feed['target_table'], hc, True)

                # Partition Table Creation and full load.
                if input_feed['lake_partitions'] != '':
                    # Read lake partition columns from input feed.
                    # two spaces: the DDL's own separator between name and type, not a typo
                    part_fields = ', '.join(
                        [f"{part_field}  string"
                         for part_field in input_feed['lake_partitions'].split(',')])

                    # Create DDL for partitioned bucketed/non-bucketed table.
                    create_ddl = f"""create external table if not exists {input_feed['lake_db']}.{input_feed['target_table']}({lake_schema}) 
                                    partitioned by ({part_fields}) clustered by ({input_feed['bucket_columns']}) 
                                    into {input_feed['no_of_buckets']} buckets stored as {input_feed['lake_storage_type']} location '{lak_tbl_loc}' """ \
                        if input_feed['bucket_columns'] != '' \
                        else \
                        f"""create external table if not exists {input_feed['lake_db']}.{input_feed['target_table']}({lake_schema}) partitioned by 
                        ({part_fields}) stored as {input_feed['lake_storage_type']} location '{lak_tbl_loc}' """
                    if input_feed['lake_partition_logic'] != '':
                        # Partitioned and bucketed table with partition type yyyymmdd|yyyy-mm
                        hc.udf.register('part_udf', partition_udf, returnType=StringType())
                        format_from, format_to = input_feed['lake_partition_logic'].split('|')
                        insert_dml = f"""insert overwrite table {input_feed['lake_db']}.{input_feed['target_table']} partition({input_feed['lake_partitions']}) select * from
                                        (select *, part_udf({input_feed['partition_deriving_columns']},'{format_from}','{format_to}') 
                                        from {input_feed['target_db']}.{input_feed['target_table']}) T"""
                    else:
                        # Partitioned and bucketed table without partition type -
                        # Column based (State column, Country colum etc.)
                        insert_dml = f"""insert overwrite table {input_feed['lake_db']}.{input_feed['target_table']} partition({input_feed['lake_partitions']}) select * from 
                        (select *, {input_feed['partition_deriving_columns']} from {input_feed['target_db']}.{input_feed['target_table']}) T"""

                # Non Partition table creation and full load
                elif input_feed['lake_partitions'] == '':
                    create_ddl = f"""create external table if not exists {input_feed['lake_db']}.{input_feed['target_table']} 
                                ({lake_schema}) stored as {input_feed['lake_storage_type']} location '{lak_tbl_loc}' """
                    insert_dml = (f"insert overwrite table {input_feed['lake_db']}.{input_feed['target_table']} "
                                  f"select * from {input_feed['target_db']}.{input_feed['target_table']}")
                log_info(f"Create DDL: {create_ddl}")
                log_info(f"Insert DML: {insert_dml}")
                hc.sql(create_ddl)
                hc.sql(insert_dml)
                hc.sql(
                    f"refresh table {input_feed['lake_db']}.{input_feed['target_table']}")
                return_code = 0
                aif_meta.status = 'Lake Success'
            except Exception as e:
                log_error(e)
                return_code = 1
                aif_meta.status = 'Lake Fail'
        else:
            return_code = 0
            aif_meta.status = 'Skipped Lake'
            log_warn('Skipped stage to lake')
    # End of table ingestion to stage
    return return_code


def stage_lake_incremental(input_feed, hc, properties, env, aif_meta):
    """
        Method: stage_lake_incremental
        Purpose: To dump data from stage to lake layer
        Arguments: Command line arguments
                :param env : "dev" "QA" "uat" "prod"
                :param input feed: the nth row of input feed list
                :param properties: project specific configuration files from conf/wc_connection.yaml
                :param hc: hive context
                :param aif_meta: Audit details that needs to be logged
    """
    return_code = 1
    if (input_feed['ingestion_type'] == 'table-based') and input_feed['destination_type'] == 'hive-table':
        if input_feed['target_db'] != '' and (int(aif_meta.source_count) != 0 or input_feed['source_db'] == ''):
            try:
                partition_columns = input_feed['lake_partitions'].split(',')
                df_lake_table = hc.sql(
                    f"select * from {input_feed['lake_db']}.{input_feed['target_table']} where 1=0")
                lake_all_columns = df_lake_table.columns
                # log_info("column list %s " % lake_all_columns)

                # map(lambda partition_column: lake_all_columns.remove(partition_column), partition_columns)
                if input_feed['lake_partitions'] != '':
                    # A for loop, not a comprehension: the lambda was only used for its side effect on lake_all_columns.
                    for partition_column in partition_columns:
                        lake_all_columns.remove(partition_column)
                    if input_feed['lake_partition_logic'] != '':
                        # Partitioned and bucketed table with partition logic yyyymmdd|yyyy-mm
                        format_from, format_to = input_feed['lake_partition_logic'].split('|')
                        hc.udf.register('part_udf', partition_udf, returnType=StringType())
                        insert_dml = f"""insert into table {input_feed['lake_db']}.{input_feed['target_table']} partition({input_feed['lake_partitions']}) select * from 
                            (select {','.join(lake_all_columns)}, part_udf({input_feed['partition_deriving_columns']},'{format_from}','{format_to}') 
                            from {input_feed['target_db']}.{input_feed['target_table']}) T"""
                    else:
                        # Partitioned and bucketed table without partition logic
                        insert_dml = f"""insert into table {input_feed['lake_db']}.{input_feed['target_table']} partition({input_feed['lake_partitions']}) select * from 
                        (select {','.join(lake_all_columns)}, {input_feed['partition_deriving_columns']} from {input_feed['target_db']}.{input_feed['target_table']}) T"""
                elif input_feed['lake_partitions'] == '':
                    insert_dml = f"""insert into table {input_feed['lake_db']}.{input_feed['target_table']} select {','.join(lake_all_columns)} 
                                    from {input_feed['target_db']}.{input_feed['target_table']}"""
                log_info(insert_dml)
                insert_data = hc.sql(insert_dml)
                log_info("DATA MIGRATED FROM STAGE TO LAKE FOR TABLE "
                         f"{input_feed['target_db']}.{input_feed['target_table']}")
                log_info(insert_data.count())
                hc.sql(f"refresh table {input_feed['lake_db']}.{input_feed['target_table']}")
                return_code = 0
                aif_meta.status = 'Lake Success'
            except Exception as e:
                log_error(e)
        else:
            return_code = 0
            aif_meta.status = 'Skipped lake'
            log_warn('Skipped stage to lake Incremental')
        # End of table ingestion to stage
    return return_code


################################################################### Intraday Delta Capture handled ###################################################################################

def stage_prelake(input_feed, hc, properties, env, aif_meta, col_list=''):
    """
        Method: stage_prelake
        Purpose: To dump data from stage to prelake layer - full/incremental
        Arguments: Command line arguments
                :param env : "dev" "QA" "uat" "prod"
                :param input feed: the nth row of input feed list
                :param properties: project specific configuration files from conf/wc_connection.yaml
                :param hc: hive context
                :param sc: spark context
                :param aif_meta: Audit details that needs to be logged
                :param col_list: File ingestion attributes and data type details
    """
    return_code = 1
    if input_feed['load_type'] == 'full':
        return_code = stage_prelake_lake_full(input_feed, hc, properties, env, aif_meta, col_list,input_feed['lake_db'],input_feed['prelake_table'],input_feed['prelake_partitions'],input_feed['prelake_partition_deriving_columns'],'PreLake')
    elif input_feed['load_type'] == 'incremental':
        return_code = stage_prelake_incremental(input_feed, hc, properties, env, aif_meta)
    elif input_feed['load_type'] == 'incremental-scd':
        return_code = stage_prelake_incremental(input_feed, hc, properties, env, aif_meta)
    return return_code

def stage_prelake_lake_full(input_feed, hc, properties, env, aif_meta, col_list,db_name,tbl_name,partition_columns,partition_deriving_columns,layer):
    """
        Method: stage_prelake_lake_full
        Purpose: To dump data from stage to prelake layer
        Arguments: Command line arguments
                :param env : "dev" "QA" "uat" "prod"
                :param input feed: the nth row of input feed list
                :param properties: project specific configuration files from conf/wc_connection.yaml
                :param hc: hive context
                :param aif_meta: Audit details that needs to be logged
                :param col_list: File ingestion attributes and data type details
    """
    return_code = 1
    iterative_insert = 'N'
    batch_dmls = []
    log_info("stage_prelake_lake_full started")
    if input_feed['ingestion_type'] == 'table-based' and input_feed['destination_type'] == 'hive-table':
        if input_feed['target_db'] != '':
            try:
                
                # Read stage table schema in order to build lake schema
                aif_meta.partition_columns = partition_columns
                lake_schema,lake_all_columns = get_schema_columns(input_feed, hc,partition_columns,input_feed['target_db'],input_feed['target_table'] )
                log_info(lake_schema)
                log_info(lake_all_columns)
                log_info("get_schema_columns to be deleted")
                
                # Get prelake table location from connection.yaml file .
                lak_tbl_loc = gen_table_location(db_name, tbl_name, properties[env])
                log_info("1 to be deleted")
                # Drop existing table and data.
                drop_table(db_name, tbl_name, hc, True)
                log_info("2 to be deleted")
                # Partition Table Creation and full load.
                if partition_columns != '':
                    # Read prelake partition columns from input feed.
                    # two spaces: the DDL's own separator between name and type, not a typo
                    part_fields = ', '.join(
                        [f"{part_field}  string"
                         for part_field in partition_columns.split(',')])

                    # Create DDL for partitioned bucketed/non-bucketed table.
                    create_ddl = f"""create external table if not exists {db_name}.{tbl_name}({lake_schema}) 
                                    partitioned by ({part_fields}) clustered by ({input_feed['bucket_columns']}) 
                                    into {input_feed['no_of_buckets']} buckets stored as {input_feed['lake_storage_type']} location '{lak_tbl_loc}' """ \
                        if input_feed['bucket_columns'] != '' \
                        else \
                        f"""create external table if not exists {db_name}.{tbl_name}({lake_schema}) partitioned by 
                        ({part_fields}) stored as {input_feed['lake_storage_type']} location '{lak_tbl_loc}' """
                    
                    if input_feed['lake_partition_logic'] != '':
                        # Partitioned and bucketed table with partition type yyyymmdd|yyyy-mm
                        hc.udf.register('part_udf', partition_udf, returnType=StringType())
                        format_from, format_to = input_feed['lake_partition_logic'].split('|')
                        insert_dml = f"""insert overwrite table {db_name}.{tbl_name} partition({partition_columns}) select * from
                                        (select {','.join(lake_all_columns)}, part_udf({partition_deriving_columns},'{format_from}','{format_to}') 
                                        from {input_feed['target_db']}.{input_feed['target_table']}) T"""
                    else:
                        # Partitioned and bucketed table without partition type -
                        # Column based (State column, Country colum etc.)
                        distinct_list = hc.sql(
                            f"select count(distinct {partition_columns}) "
                            f"from {input_feed['target_db']}.{input_feed['target_table']}").collect()[0][0]
                        log_info(distinct_list)
                        insert_dml = f"""insert overwrite table {db_name}.{tbl_name} partition({partition_columns}) select * from 
                            (select {','.join(lake_all_columns)}, {partition_deriving_columns} from {input_feed['target_db']}.{input_feed['target_table']}) T"""
                        if int(distinct_list) > 999:
                            iterative_insert = 'Y'
                            partition_list=hc.sql(
                                f"select {partition_columns},rank() over (order by {partition_columns} asc) as rnk "
                                f"from (select distinct cast({partition_columns} as int) as {partition_columns} "
                                f"from {input_feed['target_db']}.{input_feed['target_table']}) T")
                            # ceil(distinct/999) in integer arithmetic. The old expression gave a float (range() TypeError on Python 3) and 0 batches for exact multiples of 999.
                            iter_count = (int(distinct_list) + 998) // 999
                            # Batching kept as-is; removing it would be a behaviour change outside the Python 3 fix.
                            for i in range(iter_count):
                                if i == 0:
                                    value = partition_list.filter(col('rnk') == 999).select(col(partition_columns)).collect()[0][0]
                                    batch_dmls.append(insert_dml + " where cast("+partition_columns+" as int) <= "+str(value))
                                    value_old=value
                                elif iter_count - i == 1:
                                    batch_dmls.append(insert_dml + " where cast("+partition_columns+" as int) > "+str(value_old))
                                else:
                                    rnk_val = 999 + (999 * i)
                                    value = partition_list.filter(col('rnk') == rnk_val ).select(col(partition_columns)).collect()[0][0]
                                    batch_dmls.append(insert_dml + " where cast("+partition_columns+" as int) > "+str(value_old)+" and cast("+partition_columns+" as int) <= "+str(value))
                                    # Advance value_old so the batch bounds tile (batch i covers ranks 999*i+1 .. 999*(i+1)) instead of re-inserting rows above rank 999.
                                    value_old=value
                # Non Partition table creation and full load
                elif partition_columns == '':
                    create_ddl = f"""create external table if not exists {db_name}.{tbl_name} 
                                ({lake_schema}) stored as {input_feed['lake_storage_type']} location '{lak_tbl_loc}' """
                    insert_dml = (f"insert overwrite table {db_name}.{tbl_name} "
                                  f"select * from {input_feed['target_db']}.{input_feed['target_table']}")
                log_info(f"Create DDL: {create_ddl}")
                log_info("3 to be deleted")
                hc.sql(create_ddl)
                log_info("4 to be deleted")
                if iterative_insert == 'N':
                    log_info(f"Insert DML: {insert_dml}")
                    hc.sql(insert_dml)
                else:
                    # A list of statements replaces exec()/eval() of 'insert_dml_N', which fails on Python 3.
                    # UNMEASURED: this path was dead and is now live. It issues N dynamic-partition `insert overwrite` statements against one table; on Spark 3.4 the built-in writer may overwrite earlier batches.
                    # Needs a fixture with more than 999 distinct partition values to verify. Do not set partitionOverwriteMode without evidence of a failing check.
                    for batch_dml in batch_dmls:
                        log_info(f"Insert DML: {batch_dml}")
                        hc.sql(batch_dml)
                hc.sql(
                    f"refresh table {db_name}.{tbl_name}")
                log_info("5 to be deleted")
                return_code = 0
                aif_meta.status = layer+' Success'
            except Exception as e:
                log_error(e)
                return_code = 1
                aif_meta.status = layer+' Fail'
        else:
            return_code = 0
            aif_meta.status = 'Skipped '+layer
            log_warn('Skipped '+layer)
    # End of table ingestion to stage
    log_info("stage_prelake_lake_full ended")
    return return_code
    
    
def stage_prelake_incremental(input_feed, hc, properties, env, aif_meta):
    """
        Method: stage_prelake_incremental
        Purpose: To dump data from stage to prelake layer
        Arguments: Command line arguments
                :param env : "dev" "QA" "uat" "prod"
                :param input feed: the nth row of input feed list
                :param properties: project specific configuration files from conf/wc_connection.yaml
                :param hc: hive context
                :param aif_meta: Audit details that needs to be logged
    """
    return_code = 1
    log_info("stage_prelake_incremental started")
    ###########################3 REMOVE COUNT CONDITION ####################3
    if (input_feed['ingestion_type'] == 'table-based') and input_feed['destination_type'] == 'hive-table':
        if input_feed['target_db'] != '' and (int(aif_meta.source_count) != 0 or input_feed['source_db'] == ''):
            try:
                aif_meta.partition_columns = input_feed['prelake_partitions']
                lake_schema,lake_all_columns = get_schema_columns(input_feed, hc,input_feed['prelake_partitions'],input_feed['lake_db'],input_feed['prelake_table'] )
                log_info(lake_schema)
                log_info(lake_all_columns)
                log_info("get_schema_columns to be deleted")
                
                # map(lambda partition_column: lake_all_columns.remove(partition_column), partition_columns)
                if input_feed['prelake_partitions'] != '':
                    #map(lambda partition_column: lake_all_columns.remove(partition_column), partition_columns)
                    if input_feed['lake_partition_logic'] != '':
                        # Partitioned and bucketed table with partition logic yyyymmdd|yyyy-mm
                        format_from, format_to = input_feed['lake_partition_logic'].split('|')
                        hc.udf.register('part_udf', partition_udf, returnType=StringType())
                        insert_dml = f"""insert overwrite table {input_feed['lake_db']}.{input_feed['prelake_table']} partition({input_feed['prelake_partitions']}) select * from 
                            (select {','.join(lake_all_columns)}, part_udf({input_feed['prelake_partition_deriving_columns']},'{format_from}','{format_to}') 
                            from {input_feed['target_db']}.{input_feed['target_table']}) T"""
                    else:
                        # Partitioned and bucketed table without partition logic
                        insert_dml = f"""insert overwrite table {input_feed['lake_db']}.{input_feed['prelake_table']} partition({input_feed['prelake_partitions']}) select * from 
                        (select {','.join(lake_all_columns)}, {input_feed['prelake_partition_deriving_columns']} from {input_feed['target_db']}.{input_feed['target_table']}) T"""
                elif input_feed['prelake_partitions'] == '':
                    insert_dml = f"""insert into table {input_feed['lake_db']}.{input_feed['prelake_table']} select {','.join(lake_all_columns)} 
                                    from {input_feed['target_db']}.{input_feed['target_table']}"""
                log_info(insert_dml)
                insert_data = hc.sql(insert_dml)
                log_info("DATA MIGRATED FROM STAGE TO PRELAKE FOR TABLE "
                         f"{input_feed['target_db']}.{input_feed['target_table']}")
                log_info(insert_data.count())
                hc.sql(f"refresh table {input_feed['lake_db']}.{input_feed['prelake_table']}")
                return_code = 0
                aif_meta.status = 'PreLake Success'
            except Exception as e:
                log_error(e)
        else:
            return_code = 0
            aif_meta.status = 'Skipped Prelake'
            log_warn('Skipped stage to Prelake Incremental')
        # End of table ingestion to stage
    log_info("stage_prelake_incremental ended")
    return return_code    
   

def prelake_lake(input_feed, hc, properties, env, aif_meta, col_list=''):
    """
        Method: stage_prelake
        Purpose: To dump data from stage to prelake layer - full/incremental
        Arguments: Command line arguments
                :param env : "dev" "QA" "uat" "prod"
                :param input feed: the nth row of input feed list
                :param properties: project specific configuration files from conf/wc_connection.yaml
                :param hc: hive context
                :param sc: spark context
                :param aif_meta: Audit details that needs to be logged
                :param col_list: File ingestion attributes and data type details
    """
    return_code = 1
    log_info("prelake_lake called")
    if input_feed['load_type'] == 'full':
        return_code = stage_prelake_lake_full(input_feed, hc, properties, env, aif_meta, col_list,input_feed['lake_db'],input_feed['target_table'],input_feed['lake_partitions'],input_feed['lake_partition_deriving_columns'],'Lake')
    elif input_feed['load_type'] == 'incremental':
        return_code = prelake_lake_incremental(input_feed, hc, properties, env, aif_meta)
    elif input_feed['load_type'] == 'incremental-scd':
        return_code = prelake_lake_incremental(input_feed, hc, properties, env, aif_meta)
    return return_code   




def prelake_lake_incremental(input_feed, hc, properties, env, aif_meta):
    """
        Method: prelake_lake_incremental
        Purpose: To dump data from prelake to lake layer
        Arguments: Command line arguments
                :param env : "dev" "QA" "uat" "prod"
                :param input feed: the nth row of input feed list
                :param properties: project specific configuration files from conf/wc_connection.yaml
                :param hc: hive context
                :param aif_meta: Audit details that needs to be logged
    """
    return_code = 1
    log_info("prelake_lake_incremental function started")
    ###########################3 REMOVE COUNT CONDITION ####################3
    if (input_feed['ingestion_type'] == 'table-based') and input_feed['destination_type'] == 'hive-table':
        if input_feed['target_db'] != '' and (int(aif_meta.source_count) != 0 or input_feed['source_db'] == ''):
            try:
                aif_meta.partition_columns = input_feed['lake_partitions']
                lake_schema,lake_all_columns = get_schema_columns(input_feed, hc,input_feed['lake_partitions'],input_feed['lake_db'],input_feed['target_table'] )
                log_info(lake_schema)
                log_info(lake_all_columns)
                log_info("lake_schema_columns to be deleted")
                
                query = (input_feed['lake_max_column'] + ' ' + properties.get('load_threshold')).format(
                    lak_db=input_feed['lake_db'], table=input_feed['target_table'])
                log_info(f"Lake max Query: {query} ")
                #max_val= get_dlvry_id(input_feed, properties[env], hc, sc, query) 
                df = hc.sql(query)
                if df.count() == 0:
                    log_warn("No latest DLVRY_ID found for delta extraction. Please check ETL_LD_DLVRY Table")
                    max_val = None
                else:
                    max_val = ','.join([str(x[0]) for x in df.collect()])
                    insert_dlvry_ids=max_val
                    updated_dlvry_ids=[ dlvry_id for dlvry_id in aif_meta.delivery_id.split('|') if dlvry_id not in max_val.split(',') ]
                    updated_dlvry_ids=','.join(updated_dlvry_ids)
                    updated_dlvry_ids= "0"  if (updated_dlvry_ids =="" or updated_dlvry_ids is None) else updated_dlvry_ids
                           
                # map(lambda partition_column: lake_all_columns.remove(partition_column), partition_columns)
                if input_feed['lake_partitions'] != '':
                    #map(lambda partition_column: lake_all_columns.remove(partition_column), partition_columns)
                    if input_feed['lake_partition_logic'] != '':
                        # Partitioned and bucketed table with partition logic yyyymmdd|yyyy-mm
                        format_from, format_to = input_feed['lake_partition_logic'].split('|')
                        hc.udf.register('part_udf', partition_udf, returnType=StringType())
                        insert_dml = f"""insert overwrite table {input_feed['lake_db']}.{input_feed['target_table']} 
                                        partition({input_feed['lake_partitions']}) 
                                        select * 
                                        from 
                                        (   select 
                                            {','.join(lake_all_columns)}, 
                                            part_udf({input_feed['lake_partition_deriving_columns']},'{format_from}','{format_to}') 
                                            from 
                                            {input_feed['lake_db']}.{input_feed['prelake_table']}
                                            where cast(glb_etl_job_id as int) in ({aif_meta.glb_etl_job_id.replace('|',',')})
                                            and cast(dlvry_id as int) in ({max_val})
                                        ) T"""
                    else:
                        # Partitioned and bucketed table without partition logic
                        insert_dml = f"""insert overwrite table {input_feed['lake_db']}.{input_feed['target_table']} 
                                        partition({input_feed['lake_partitions']}) 
                                        select * 
                                        from 
                                        (
                                            select 
                                            {','.join(lake_all_columns)}, 
                                            {input_feed['lake_partition_deriving_columns']} 
                                            from 
                                            {input_feed['lake_db']}.{input_feed['prelake_table']}
                                            where cast(glb_etl_job_id as int) in ({aif_meta.glb_etl_job_id.replace('|',',')})
                                            and cast(dlvry_id as int) in ({max_val})
                                        ) T"""
                        
                        prelake_updated = f"""select {','.join(lake_all_columns)},{input_feed['lake_partition_deriving_columns']} 
                                             from {input_feed['lake_db']}.{input_feed['prelake_table']} 
                                             where cast(glb_etl_job_id as int) in ({aif_meta.glb_etl_job_id.replace('|',',')}) and cast(dlvry_id as int) in ({updated_dlvry_ids})
                                          """
                                                
                        lake_updated = f"""select {','.join(lake_all_columns)},{input_feed['lake_partition_deriving_columns']}  
                                          from {input_feed['lake_db']}.{input_feed['target_table']} 
                                          where cast(dlvry_id as int) in ({updated_dlvry_ids})
                                       """
                            
                elif input_feed['lake_partitions'] == '':
                    insert_dml = f"""insert into table {input_feed['lake_db']}.{input_feed['target_table']} select {','.join(lake_all_columns)} 
                                    from {input_feed['target_db']}.{input_feed['target_table']}"""
                log_info(insert_dml)
                
                # Update partition code added and it will be run only when there are updated delivery id found.
                
                log_info("Update only if updated_dlvry_ids has delivery_ids")
                update_status=0
                if updated_dlvry_ids!= "0":
                    if properties[env]["lake_count_validation"] == "yes":
                        #######################################################################################################
                        lake_total_count_b,lake_insert_count_b,lake_update_count_b=get_total_insert_update_count(input_feed, hc,aif_meta,insert_dlvry_ids,updated_dlvry_ids,input_feed['lake_db'],input_feed['target_table'])
                        log_info("Before Update/Insert count : Total-"+str(lake_total_count_b)+" Insert-"+str(lake_insert_count_b)+" Update-"+str(lake_update_count_b))               
                        #######################################################################################################
                    
                    log_info("prelake_updated query : " + prelake_updated)                
                    df_prelake_updated = hc.sql(prelake_updated)
                    log_info("lake_updated query : " + lake_updated) 
                    df_lake_updated = hc.sql(lake_updated)
                    
                    #on_conditions="""[col(df_lake_updated.{dlvry}) == col(df_prelake_updated.{dlvry}), col(df_lake_updated.{pk}) == col(df_prelake_updated.{pk}), col(df_lake_updated.OE_TECH_VLD_FROM_TS) == col(df_prelake_updated.OE_TECH_VLD_FROM_TS)]""".format(pk=input_feed['primary_key'].upper(),dlvry=input_feed['lake_partitions'] )
                    #log_info("on_conditions : " + on_conditions)
                    #filter_conditions="""col(df_prelake_updated.{pk}).isNull()""".format( pk=input_feed['primary_key'].upper(),dlvry=input_feed['lake_partitions'])
                    #log_info("filter_conditions : " + filter_conditions)
                    
                    df_unchanged=df_lake_updated.join(df_prelake_updated, (df_lake_updated[input_feed['lake_partitions']] == df_prelake_updated[input_feed['lake_partitions']]) & (df_lake_updated[input_feed['primary_key']] == df_prelake_updated[input_feed['primary_key']]) & (df_lake_updated["OE_TECH_VLD_FROM_TS"] == df_prelake_updated["OE_TECH_VLD_FROM_TS"]) , "left").filter(df_prelake_updated[input_feed['primary_key']].isNull()).select(df_lake_updated['*'])  # select("df_lake_updated.*")  
                    
                    # union (by position), not unionByName: the right side comes from a join in lake-table column order, so unionByName could silently reorder columns.
                    df_updated=df_prelake_updated.union(df_unchanged)
                    log_info(f"UNION QUERY count: {df_updated.count()} ")

                    update_status=overwrite_partitions(input_feed, hc, properties, env, aif_meta,df_updated,updated_dlvry_ids,input_feed['lake_db'],input_feed['target_table'],input_feed['lake_partitions'])
                
                if update_status==0:
                    insert_data = hc.sql(insert_dml)
                    log_info("DATA MIGRATED FROM PRELAKE TO LAKE FOR TABLE "
                             f"{input_feed['target_db']}.{input_feed['target_table']}")
                    log_info(insert_data.count())
                    hc.sql(f"refresh table {input_feed['lake_db']}.{input_feed['target_table']}")
                    return_code = 0
                    aif_meta.status = 'Lake Success'
                    if properties[env]["lake_count_validation"] == "yes" and updated_dlvry_ids!= "0":
                        #######################################################################################################
                        lake_total_count_a,lake_insert_count_a,lake_update_count_a=get_total_insert_update_count(input_feed, hc,aif_meta,insert_dlvry_ids,updated_dlvry_ids,input_feed['lake_db'],input_feed['target_table'])
                        log_info("After Update/Insert count : Total-"+str(lake_total_count_a)+" Insert-"+str(lake_insert_count_a)+" Update-"+str(lake_update_count_a))
                        if lake_total_count_a != lake_total_count_b+lake_insert_count_a:
                            log_info("Error : Lake count mismatch before and after Insert/Update operation")
                            return_code = 1
                            aif_meta.status = 'Lake Fail'
                        #######################################################################################################                    
            except Exception as e:
                log_error(e)
        else:
            return_code = 0
            aif_meta.status = 'Skipped Lake'
            log_warn('Skipped PreLake to Lake Incremental')
        # End of table ingestion to stage
    log_info("prelake_lake_incremental function ended")
    return return_code

