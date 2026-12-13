import sys

sys.dont_write_bytecode = True
import re
from functools import reduce
from pyspark.sql import DataFrame
from src.utils.df_utils import log_error, log_warn, log_info, gen_table_location, \
    drop_table, run_cmd
#####################################################
#File Name: aif_lake_work.py
#Type: Pyspark
#Purpose: To ingest "active data" from lake to work layer - full/incremental
#Created: 06/07/2018
#Last Updated: 25/10/2019
#Author: Infosys
#####################################################

def lake_work(input_feed, hc, properties, env, aif_meta, col_list=''):
    """
        Method: lake_work
        Purpose: To ingest active records only for transformation purpose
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
        if input_feed['work_db'] != '' and int(aif_meta.source_count) != 0:
            try:
                lake_schema = hc.sql(
                    'describe {db}.{tbl}'.format(db=input_feed['lake_db'], tbl=input_feed['target_table']))
                c_names = map(lambda c: '`' + c[0] + '`' if c[0].startswith('_') else c[0],
                              lake_schema.select("col_name").collect())
                c_dtypes = map(lambda c: c[0], lake_schema.select("data_type").collect())
                work_schema_temp = ','.join(map(lambda e: e[0] + " " + e[1], zip(c_names, c_dtypes)))
                work_schema = re.sub(r'\,{}.*'.format(input_feed['lake_partition']), '', work_schema_temp)
                wrk_tbl_loc = gen_table_location(input_feed['work_db'], input_feed['target_table'], properties[env])
                # drop_table was called with four arguments, so `True` bound to properties_env and deleteData stayed False; pass properties[env] then True like the other call sites.
                drop_table(input_feed['work_db'], input_feed['target_table'], hc, properties[env], True)
                hc.sql(
                    '''create external table if not exists {db}.{tbl} ( {schema} ) stored as {serde} location '{loc}' '''
                        .format(db=input_feed['work_db'], tbl=input_feed['target_table'], schema=work_schema,
                                serde='parquet', loc=wrk_tbl_loc))
                data_unique = hc.sql(
                    '''select *, rank() over (partition by {wrk_part} order by {wrk_rnk} ) as recent_rec from {lak_db}.{lak_tbl}'''
                        .format(wrk_part=input_feed['work_partition'], wrk_rnk=input_feed['work_rank_columns'],
                                lak_db=input_feed['lake_db'], lak_tbl=input_feed['target_table']))
                data_unique.filter(data_unique["recent_rec"] == 1).createOrReplaceTempView('data_unique_table')
                where_condition = input_feed['work_where_condition']
                if where_condition == "":
                    where_condition = '1 = 1'
                else:
                    where_condition = input_feed['work_where_condition']
                final_data_unique = hc.sql(
                    'select * from data_unique_table where {whr_cond}'.format(whr_cond=where_condition))
                final_data_unique_filter = reduce(DataFrame.drop, ['recent_rec', input_feed['lake_partition']],
                                                  final_data_unique)
                final_data_unique_filter.createOrReplaceTempView('final_data_unique_filter_table')
                hc.sql('insert overwrite table {db}.{tbl} select * from final_data_unique_filter_table'.format(
                    db=input_feed['work_db'], tbl=input_feed['target_table']))
                hc.sql('refresh table {db}.{tbl}'.format(db=input_feed['work_db'], tbl=input_feed['target_table']))
                return_code = 0
            # Catch Exception (not just IOError) so a work-layer fault is logged and reported as a failed layer instead of killing the driver; matches the sibling layers.
            except Exception as e:  # noqa: BLE001
                log_error(e)
        else:
            return_code = 0
            log_warn('Skipped lake to work')
    # End of table ingestion to stage
    else:
        return_code = 0
        log_warn('Skipped lake to wrok')
    # End of file ingestion to stage
    return return_code