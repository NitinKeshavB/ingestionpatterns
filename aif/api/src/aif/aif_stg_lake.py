from pyspark.sql.functions import lit
from pyspark.sql.functions import *
from datetime import datetime
import time
from src.utils.df_utils import run_cmd, log_error, log_info, log_warn, get_table_location, drop_table
import json
import requests
import datetime as F
from src.utils.df_utils import save_hive

def stg_to_lake(sc,hc,aif_meta,input_feed,properties, args,tbl_exist_ind):
    return_code = 0
    env = args.env.upper()
    try:
        if input_feed['load_type'] == 'full':
            drop_table(input_feed['lake_db'], input_feed['lake_table'], hc, properties[env], True)
            lake_tbl_loc = get_table_location(input_feed['lake_db'], input_feed['lake_table'],
                                                    properties[env])
            hc.sql(("create table {db}.{tbl} like {stg_db}.{stg_tbl} location '{loc}'")
                       .format(db=input_feed['lake_db'], tbl=input_feed['lake_table'], stg_db=input_feed['target_db'],
                               stg_tbl=input_feed['target_table'],
                               loc=lake_tbl_loc))
            
        final_df=hc.read.table(input_feed['target_db'] + "." + input_feed['target_table'])
        save_hive(hc, final_df,input_feed['lake_db'], input_feed['lake_table'], mode="append")
        aif_meta.status = 'Lake Success'
        try:
            hc.sql(f"msck repair table {input_feed['lake_db']}.{input_feed['lake_table']}")
            log_info(f"MSCK REPAIR TABLE executed successfully for {input_feed['lake_db']}.{input_feed['lake_table']}")
        except:
            log_info(f"table {input_feed['lake_db']}.{input_feed['lake_table']} is not partitioned, skipping MSCK REPAIR TABLE")
    except Exception as e:
        log_error(e)
        return_code = 1
        aif_meta.status = 'Stage Fail'
        log_error('Stage to lake is Fail for table {db}.{tbl}'.format(db=input_feed['lake_db'],
                                                                        tbl=input_feed['lake_table']))
    return return_code
