from src.utils.df_utils import log_error, log_warn, log_info, drop_table, gen_table_location, run_cmd, \
    normalise_datetime_pattern, datetime_pattern_width
from pyspark.sql.types import StringType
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
    elif input_feed['load_type'] == 'incremental' :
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
                    'describe {db}.{tbl}'.format(db=input_feed['target_db'], tbl=input_feed['target_table']))
                c_names = list(map(lambda c: '`' + c[0] + '`' if c[0].startswith('_') else c[0],
                              stage_schema.select("col_name").collect()))
                c_dtypes = list(map(lambda c: c[0], stage_schema.select("data_type").collect()))

                # Construct lake schema - columns and data types
                lake_schema = ','.join(list(map(lambda element: element[0] + " " + element[1], zip(c_names, c_dtypes))))

                # Get lake table location from connection.yaml file .
                lak_tbl_loc = gen_table_location(input_feed['lake_db'], input_feed['target_table'], properties[env])

                # Drop existing table and data.
                drop_table(input_feed['lake_db'], input_feed['target_table'], hc, properties[env], True)

                # Partition Table Creation and full load.
                if input_feed['lake_partitions'] != '':
                    # Read lake partition columns from input feed.
                    part_fields = ', '.join(
                        list(map(lambda part_field: part_field + '  string', input_feed['lake_partitions'].split(','))))
                    # Create DDL for partitioned bucketed/non-bucketed table.
                    create_ddl = '''create external table if not exists {db}.{tbl}({schema}) 
                                    partitioned by ({part_field}) clustered by ({buck_fields}) 
                                    into {no_buck} buckets stored as {serde} location '{loc}' '''.format(
                        db=input_feed['lake_db'], tbl=input_feed['target_table'],
                        schema=lake_schema,
                        part_field=part_fields,
                        buck_fields=input_feed['bucket_columns'],
                        no_buck=input_feed['no_of_buckets'],
                        serde=input_feed['lake_storage_type'],
                        loc=lak_tbl_loc) \
                        if input_feed['bucket_columns'] != '' \
                        else \
                        '''create external table if not exists {db}.{tbl}({schema}) partitioned by 
                        ({part_field}) stored as {serde} location '{loc}' '''.format(
                            db=input_feed['lake_db'], tbl=input_feed['target_table'], schema=lake_schema,
                            part_field=part_fields,
                            serde=input_feed['lake_storage_type'],
                            loc=lak_tbl_loc)
                    if input_feed['lake_partition_logic'] != '':
                        # Partitioned and bucketed table with partition type yyyymmdd|yyyy-mm
                        format_from, format_to = input_feed['lake_partition_logic'].split('|')
                        # Normalise the feed's pattern for java.time and parse only the prefix it can consume; see normalise_datetime_pattern in src/utils/df_utils.py.
                        parse_fmt = normalise_datetime_pattern(format_from)
                        parse_width = datetime_pattern_width(parse_fmt)
                        out_fmt = normalise_datetime_pattern(format_to)
                        # Both patterns are logged because a wrong translation writes a wrong partition value instead of raising.
                        log_info('lake_partition_logic {lp}: parse "{ff}" -> "{pf}" over the first '
                                 '{w} characters; format "{ft}" -> "{of}"'.format(
                                     lp=input_feed['lake_partition_logic'], ff=format_from,
                                     pf=parse_fmt, w=parse_width, ft=format_to, of=out_fmt))
                        insert_dml = '''insert overwrite table {db}.{tbl} partition({part_fields}) select * from ( select *, date_format(to_timestamp(substr({derive_from},1,{parse_width}),"{format_from}"),"{format_to}") as {part_fields} from {stg_db}.{stg_tbl}) T'''.format(
                            db=input_feed['lake_db'], tbl=input_feed['target_table'],
                            part_fields=input_feed['lake_partitions'],
                            derive_from=input_feed['partition_deriving_columns'],
                            parse_width=parse_width,
                            format_from=parse_fmt,
                            format_to=out_fmt,
                            stg_db=input_feed['target_db'],
                            stg_tbl=input_feed['target_table'])
                    else:
                        # Partitioned and bucketed table without partition type -
                        # Column based (State column, Country colum etc.)
                        insert_dml = '''insert overwrite table {db}.{tbl} partition({part_fields}) select * from 
                        (select *, {derive_from} from {stg_db}.{stg_tbl}) T'''.format(
                            db=input_feed['lake_db'], tbl=input_feed['target_table'],
                            part_fields=input_feed['lake_partitions'],
                            derive_from=input_feed['partition_deriving_columns'],
                            stg_db=input_feed['target_db'],
                            stg_tbl=input_feed['target_table'])

                # Non Partition table creation and full load
                elif input_feed['lake_partitions'] == '':
                    create_ddl = '''create external table if not exists {db}.{tbl} 
                                ({schema}) stored as {serde} location '{loc}' '''.format(
                        db=input_feed['lake_db'], tbl=input_feed['target_table'],
                        schema=lake_schema, serde=input_feed['lake_storage_type'],
                        loc=lak_tbl_loc)
                    insert_dml = '''insert overwrite table {db}.{tbl} select * from {stg_db}.{stg_tbl}'''.format(
                        db=input_feed['lake_db'], tbl=input_feed['target_table'], stg_db=input_feed['target_db'],
                        stg_tbl=input_feed['target_table'])

                hc.sql(create_ddl)
                hc.sql(insert_dml)
                hc.sql(
                    '''refresh table {db}.{tbl}'''.format(db=input_feed['lake_db'], tbl=input_feed['target_table']))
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
        if input_feed['target_db'] != '' and int(aif_meta.source_count) != 0:
            try:
                partition_columns = input_feed['lake_partitions'].split(',')
                df_lake_table = hc.sql("select * from {lak_db}.{table} where 1=0".format(lak_db=input_feed['lake_db'],
                                                                                         table=input_feed[
                                                                                             'target_table']))
                lake_all_columns = df_lake_table.columns
                if input_feed['lake_partitions'] != '':
                    list(map(lambda partition_column: lake_all_columns.remove(partition_column), partition_columns))
                    if input_feed['lake_partition_logic'] != '':
                        # Partitioned and bucketed table with partition logic yyyymmdd|yyyy-mm
                        format_from, format_to = input_feed['lake_partition_logic'].split('|')
                        # Same translation as the full-load twin in stage_lake_full above.
                        parse_fmt = normalise_datetime_pattern(format_from)
                        parse_width = datetime_pattern_width(parse_fmt)
                        out_fmt = normalise_datetime_pattern(format_to)
                        log_info('lake_partition_logic {lp}: parse "{ff}" -> "{pf}" over the first '
                                 '{w} characters; format "{ft}" -> "{of}"'.format(
                                     lp=input_feed['lake_partition_logic'], ff=format_from,
                                     pf=parse_fmt, w=parse_width, ft=format_to, of=out_fmt))
                        insert_dml = '''insert into table {db}.{tbl} partition({part_fields}) select * from ( select {col_list}, date_format(to_timestamp(substr({derive_from},1,{parse_width}),"{format_from}"),"{format_to}") from {stg_db}.{stg_tbl}) T'''.format(
                            db=input_feed['lake_db'], tbl=input_feed['target_table'],
                            col_list=','.join(lake_all_columns),
                            part_fields=input_feed['lake_partitions'],
                            derive_from=input_feed['partition_deriving_columns'],
                            parse_width=parse_width,
                            format_from=parse_fmt,
                            format_to=out_fmt,
                            stg_db=input_feed['target_db'],
                            stg_tbl=input_feed['target_table'])
                    else:
                        # Partitioned and bucketed table without partition logic
                        insert_dml = '''insert into table {db}.{tbl} partition({part_fields}) select * from 
                        (select {col_list}, {derive_from} from {stg_db}.{stg_tbl}) T'''.format(
                            db=input_feed['lake_db'], tbl=input_feed['target_table'],
                            col_list=','.join(lake_all_columns),
                            part_fields=input_feed['lake_partitions'],
                            derive_from=input_feed['partition_deriving_columns'],
                            stg_db=input_feed['target_db'],
                            stg_tbl=input_feed['target_table'])
                elif input_feed['lake_partitions'] == '':
                    insert_dml = '''insert into table {db}.{tbl} select {col_list} 
                                    from {stg_db}.{stg_tbl}'''.format(
                        db=input_feed['lake_db'], tbl=input_feed['target_table'], col_list=','.join(lake_all_columns),
                        stg_db=input_feed['target_db'],
                        stg_tbl=input_feed['target_table'])
                log_info(insert_dml)
                insert_data = hc.sql(insert_dml)
                log_info("DATA MIGRATED FROM STAGE TO LAKE FOR TABLE {stg_db}.{stg_tbl}".format(
                    stg_db=input_feed['target_db'], stg_tbl=input_feed['target_table']))
                log_info(insert_data.count())
                hc.sql('''refresh table {db}.{tbl}'''.format(db=input_feed['lake_db'], tbl=input_feed['target_table']))
                return_code = 0
                aif_meta.status = 'Lake Success'
            except Exception as e:
                log_error(e)
                return_code = 1
                aif_meta.status = 'Lake Fail'
        else:
            return_code = 0
            aif_meta.status = 'Skipped Lake'
            log_warn('Skipped stage to lake Incremental')
        # End of table ingestion to stage
    return return_code
