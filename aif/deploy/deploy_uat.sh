#!/bin/bash

##################Deployment steps for UAT AIF file ingestion#############################

cd idp_aif/file_ingestion
zip -r src.zip src

cd ../../idp_aif/sql
zip -r src.zip src

cd ../../idp_aif/file_export
zip -r src.zip src

cd ../../idp_aif/db2
zip -r src.zip src

cd ../../idp_aif/api
zip -r src.zip src

cd ../../idp_aif/oracle
zip -r src.zip src

cd ../../idp_aif/azure_blob
zip -r src.zip src

cd ../../

date=`date +%Y%m%d`

####################File ingestion deployment###################################################

hadoop fs -rm -r /opt/apps/uat/idp_aif/file_ingestion/lib/*

hadoop fs -rm -r /opt/apps/uat/idp_aif/file_ingestion/conf/*

hadoop fs -rm -r /opt/apps/uat/idp_aif/pre_processing/*

hadoop fs -rm -r /opt/apps/uat/idp_aif/post_processing/*

hadoop fs -put -f idp_aif/file_ingestion/src.zip  /opt/apps/uat/idp_aif/file_ingestion/lib/

hadoop fs -put -f idp_aif/file_ingestion/src/aif_run.py /opt/apps/uat/idp_aif/file_ingestion/lib/

hadoop fs -put -f idp_aif/file_ingestion/conf/uat/*  /opt/apps/uat/idp_aif/file_ingestion/conf/

hadoop fs -put -f idp_aif/pre_processing/*  /opt/apps/uat/idp_aif/pre_processing/

hadoop fs -put -f idp_aif/post_processing/*  /opt/apps/uat/idp_aif/post_processing/

####################File export deployment###################################################

hadoop fs -rm -r /opt/apps/uat/idp_aif/file_export/lib/*

hadoop fs -rm -r /opt/apps/uat/idp_aif/file_export/conf/*

hadoop fs -put -f idp_aif/file_export/src.zip  /opt/apps/uat/idp_aif/file_export/lib/

hadoop fs -put -f idp_aif/file_export/src/aif_run.py /opt/apps/uat/idp_aif/file_export/lib/

hadoop fs -put -f idp_aif/file_export/conf/uat/*  /opt/apps/uat/idp_aif/file_export/conf/

##################Deployment steps for UAT AIF SQL ingestion#############################

hadoop fs -rm -r /opt/apps/uat/idp_aif/sql/lib/*

hadoop fs -rm -r /opt/apps/uat/idp_aif/sql/conf/*

hadoop fs -rm -r /opt/apps/uat/idp_aif/sql/bin/*

hadoop fs -put -f idp_aif/sql/src.zip  /opt/apps/uat/idp_aif/sql/lib/

hadoop fs -put -f idp_aif/sql/src/aif_run.py /opt/apps/uat/idp_aif/sql/lib/

hadoop fs -put -f idp_aif/sql/bin/* /opt/apps/uat/idp_aif/sql/bin/

hadoop fs -put -f idp_aif/sql/conf/uat/* /opt/apps/uat/idp_aif/sql/conf/

####################DB2 ingestion deployment###################################################

hadoop fs -rm -r /opt/apps/uat/idp_aif/db2/lib/*

hadoop fs -rm -r /opt/apps/uat/idp_aif/db2/conf/*

hadoop fs -put -f idp_aif/db2/src.zip  /opt/apps/uat/idp_aif/db2/lib/

hadoop fs -put -f idp_aif/db2/src/aif_run.py /opt/apps/uat/idp_aif/db2/lib/

hadoop fs -put -f idp_aif/db2/conf/uat/*  /opt/apps/uat/idp_aif/db2/conf/

####################API ingestion deployment###################################################

hadoop fs -rm -r /opt/apps/uat/idp_aif/api/lib/*

hadoop fs -rm -r /opt/apps/uat/idp_aif/api/conf/*

hadoop fs -put -f idp_aif/api/src.zip  /opt/apps/uat/idp_aif/api/lib/

hadoop fs -put -f idp_aif/api/src/aif_run.py /opt/apps/uat/idp_aif/api/lib/

hadoop fs -put -f idp_aif/api/conf/uat/*  /opt/apps/uat/idp_aif/api/conf/

####################ORACLE ingestion deployment###################################################

hadoop fs -rm -r /opt/apps/uat/idp_aif/oracle/lib/*

hadoop fs -rm -r /opt/apps/uat/idp_aif/oracle/conf/*

hadoop fs -rm -r /opt/apps/uat/idp_aif/oracle/bin/*

hadoop fs -put -f idp_aif/oracle/src.zip  /opt/apps/uat/idp_aif/oracle/lib/

hadoop fs -put -f idp_aif/oracle/src/aif_run.py /opt/apps/uat/idp_aif/oracle/lib/

hadoop fs -put -f idp_aif/oracle/bin/*  /opt/apps/uat/idp_aif/oracle/bin/

hadoop fs -put -f idp_aif/oracle/conf/uat/*  /opt/apps/uat/idp_aif/oracle/conf/

####################Azure Blob deployment###################################################

hadoop fs -rm -r /opt/apps/uat/idp_aif/azure_blob/lib/*

hadoop fs -rm -r /opt/apps/uat/idp_aif/azure_blob/conf/*

hadoop fs -put -f idp_aif/azure_blob/src.zip  /opt/apps/uat/idp_aif/azure_blob/lib/

hadoop fs -put -f idp_aif/azure_blob/src/aif_run.py /opt/apps/uat/idp_aif/azure_blob/lib/

hadoop fs -put -f idp_aif/azure_blob/conf/uat/*  /opt/apps/uat/idp_aif/azure_blob/conf/

####################Adhoc scripts deployment###################################################

hadoop fs -rm -r /opt/apps/uat/idp_aif/adhoc_scripts/*

hadoop fs -put -f idp_aif/deploy/adhoc_scripts/uat/$date/* /opt/apps/uat/idp_aif/adhoc_scripts/


####################Util scripts deployment###################################################

hadoop fs -rm -r /opt/apps/uat/idp_aif/utils/*

hadoop fs -put -f idp_aif/utils/* /opt/apps/uat/idp_aif/utils/

#####################Deployment Steps end here#########################################

