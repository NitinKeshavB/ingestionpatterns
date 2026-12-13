import sys

sys.path.append("src.zip")
from src.run.create_spark_session import *
from src.utils.df_utils import *
from src.aif.itmp_meta import *
from datetime import datetime, date
import getpass
import argparse, yaml, csv, string, json
#!/bin/python
#####################################################
#File Name: itmp_control_run.py
#Type: Pyspark
#Purpose: To update control table data for the workflow batch
#Created: 08/12/2020
#Last Updated: 08/12/2020
#Author: Virtusa
#####################################################

if __name__ == "__main__":
    """
        Method: Main
        Arguments: Command line arguments 
                :param env : "dev" "QA" "uat" "prod"
                :param conf_file: project specific configuration files - conf/wc_connection.yaml
                :param mode: "yarn", "client"  
    """
    parser = argparse.ArgumentParser()
    requiredNamed = parser.add_argument_group('required named arguments')
    requiredNamed.add_argument('--env', help='Provide environment [DEV, QA, PRD, UAT]', required=True)
    requiredNamed.add_argument('--conf_file',
                               help='Please provide connection configuration yaml file [/user/xyz/abc.yml]',
                               required=True)
    parser.add_argument("--mode")
    args = parser.parse_args()
    env = args.env.upper()

    properties = {}
    table_columns = {}
    # Read project specific connection.yaml file - eg: wc_connection.yaml
    with open(args.conf_file, 'r') as con:
        try:
            properties = yaml.load(con)
            log_info("Read wc_connections file !")
        except yaml.YAMLError as exc:
            log_error(exc)
            sys.exit(1)

    try:
        s = create_spark_session("AIF", "local[4]" if args.mode is None else args.mode)
    except Exception as e:
        log_info(e)
        log_error(e)
        sys.exit(1)
    (sc, hc) = s.get_sc_hc()
    APP_ID = sc.applicationId
    os.environ["HADOOP_CONF_DIR"] = '/etc/hadoop/conf/'
    os.environ["HADOOP_ROOT_LOGGER"] = 'ERROR'

    # path for audit file creation
    meta_file = properties[env]["itmp_path"] + "/" + time_stamped(properties[env][
                                                                      'lob'] + '_ingestion_metadata_') + '.csv'
    meta_wb = write_to_hdfs(meta_file)

    # Audit data information
    BATCH_BUNDLE1 = 'INJECTION'
    SOURCE1 = 'GDW'
    DOMAIN1 = 'PERSON'
    GDW_DELIVERY_IDS1 = '1'
    TOTAL_REFRESHED_TABLES1 = 0
    TOTAL_FAILED_TABLES1 = 0
    JOB_START_DATETIME1 = date_time_now()
    JOB_END_DATETIME1 = ''
    JOB_STATUS1 = 'RUNNING'
    BATCH_ID1 = '1'

    BATCH_BUNDLE2 = 'INJECTION'
    SOURCE2 = 'GDW'
    DOMAIN2 = 'PERSON'
    GDW_DELIVERY_IDS2 = '1'
    TOTAL_REFRESHED_TABLES2 = 10
    TOTAL_FAILED_TABLES2 = 0
    JOB_START_DATETIME2 = ''
    JOB_END_DATETIME2 = date_time_now()
    JOB_STATUS2 = 'SUCCESS'
    BATCH_ID2 = '1'

    BATCH_BUNDLE3 = 'HUB'
    SOURCE3 = 'GDW'
    DOMAIN3 = 'PERSON'
    GDW_DELIVERY_IDS3 = '1'
    TOTAL_REFRESHED_TABLES3 = 0
    TOTAL_FAILED_TABLES3 = 0
    JOB_START_DATETIME3 = date_time_now()
    JOB_END_DATETIME3 = ''
    JOB_STATUS3 = 'RUNNING'
    BATCH_ID3 = '2'

    BATCH_BUNDLE4 = 'HUB'
    SOURCE4 = 'GDW'
    DOMAIN4 = 'PERSON'
    GDW_DELIVERY_IDS4 = '1'
    TOTAL_REFRESHED_TABLES4 = 4
    TOTAL_FAILED_TABLES4 = 0
    JOB_START_DATETIME4 = ''
    JOB_END_DATETIME4 = date_time_now()
    JOB_STATUS4 = 'SUCCESS'
    BATCH_ID4 = '2'

    BATCH_BUNDLE5 = 'MART'
    SOURCE5 = 'HUB'
    DOMAIN5 = 'FINANCE'
    GDW_DELIVERY_IDS5 = ''
    TOTAL_REFRESHED_TABLES5 = 0
    TOTAL_FAILED_TABLES5 = 0
    JOB_START_DATETIME5 = date_time_now()
    JOB_END_DATETIME5 = ''
    JOB_STATUS5 = 'RUNNING'
    BATCH_ID5 = '3'

    BATCH_BUNDLE6 = 'MART'
    SOURCE6 = 'HUB'
    DOMAIN6 = 'FINANCE'
    GDW_DELIVERY_IDS6 = ''
    TOTAL_REFRESHED_TABLES6 = 1
    TOTAL_FAILED_TABLES6 = 0
    JOB_START_DATETIME6 = ''
    JOB_END_DATETIME6 = date_time_now()
    JOB_STATUS6 = 'SUCCESS'
    BATCH_ID6 = '3'


    itmp_meta1 = ITMPMeta(BATCH_BUNDLE1, SOURCE1, DOMAIN1, GDW_DELIVERY_IDS1,
                               TOTAL_REFRESHED_TABLES1,
                               TOTAL_FAILED_TABLES1,
                               JOB_START_DATETIME1, JOB_END_DATETIME1,
                               JOB_STATUS1, BATCH_ID1,
                               APP_ID)


    itmp_meta_write(meta_wb, itmp_meta1, itmp_meta1.job_status)
    log_info("itmp_meta1.job_status  : %s" % itmp_meta1.job_status)

    itmp_meta2 = ITMPMeta(BATCH_BUNDLE2, SOURCE2, DOMAIN2, GDW_DELIVERY_IDS2,
                               TOTAL_REFRESHED_TABLES2,
                               TOTAL_FAILED_TABLES2,
                               JOB_START_DATETIME2, JOB_END_DATETIME2,
                               JOB_STATUS2, BATCH_ID2,
                               APP_ID)


    itmp_meta_write(meta_wb, itmp_meta2, itmp_meta2.job_status)
    log_info("itmp_meta2.job_status  : %s" % itmp_meta2.job_status)


    itmp_meta3 = ITMPMeta(BATCH_BUNDLE3, SOURCE3, DOMAIN3, GDW_DELIVERY_IDS3,
                               TOTAL_REFRESHED_TABLES3,
                               TOTAL_FAILED_TABLES3,
                               JOB_START_DATETIME3, JOB_END_DATETIME3,
                               JOB_STATUS3, BATCH_ID3,
                               APP_ID)


    itmp_meta_write(meta_wb, itmp_meta3, itmp_meta3.job_status)
    log_info("itmp_meta1.job_status  : %s" % itmp_meta3.job_status)

    itmp_meta4 = ITMPMeta(BATCH_BUNDLE4, SOURCE4, DOMAIN4, GDW_DELIVERY_IDS4,
                               TOTAL_REFRESHED_TABLES4,
                               TOTAL_FAILED_TABLES4,
                               JOB_START_DATETIME4, JOB_END_DATETIME4,
                               JOB_STATUS4, BATCH_ID4,
                               APP_ID)


    itmp_meta_write(meta_wb, itmp_meta4, itmp_meta4.job_status)
    log_info("itmp_meta4.job_status  : %s" % itmp_meta4.job_status)


    itmp_meta5 = ITMPMeta(BATCH_BUNDLE5, SOURCE5, DOMAIN5, GDW_DELIVERY_IDS5,
                               TOTAL_REFRESHED_TABLES5,
                               TOTAL_FAILED_TABLES5,
                               JOB_START_DATETIME5, JOB_END_DATETIME5,
                               JOB_STATUS5, BATCH_ID5,
                               APP_ID)


    itmp_meta_write(meta_wb, itmp_meta5, itmp_meta5.job_status)
    log_info("itmp_meta5.job_status  : %s" % itmp_meta5.job_status)


    itmp_meta6 = ITMPMeta(BATCH_BUNDLE6, SOURCE6, DOMAIN6, GDW_DELIVERY_IDS6,
                               TOTAL_REFRESHED_TABLES6,
                               TOTAL_FAILED_TABLES6,
                               JOB_START_DATETIME6, JOB_END_DATETIME6,
                               JOB_STATUS6, BATCH_ID6,
                               APP_ID)


    itmp_meta_write(meta_wb, itmp_meta6, itmp_meta6.job_status)
    log_info("itmp_meta1.job_status  : %s" % itmp_meta6.job_status)

    meta_wb.stdin.close()
    meta_wb.wait()
    sc.stop()
