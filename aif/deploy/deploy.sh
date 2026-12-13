#!/bin/bash

##################Deployment steps for PROD AIF file ingestion#############################
ENV=$1
AZURE_STORAGE=$2



cd idp_aif/file_ingestion
zip -r src.zip src

cd ../../idp_aif/sql
zip -r src.zip src

cd ../../idp_aif/file_export
zip -r src.zip src

cd ../../idp_aif/db2
zip -r src.zip src

cd ../../idp_aif/postgres
zip -r src.zip src

cd ../../idp_aif/api
zip -r src.zip src

cd ../../idp_aif/oracle
zip -r src.zip src

cd ../../idp_aif/db2_export
zip -r src.zip src

cd ../../idp_aif/stream
zip -r src.zip src

cd ../../idp_aif/azure_blob
zip -r src.zip src

cd ../../

date=`date +%Y%m%d`

####################File ingestion deployment###################################################

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/file_ingestion/lib/*

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/file_ingestion/conf/*

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/pre_processing/*

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/post_processing/*

hadoop fs -put -f idp_aif/file_ingestion/src.zip   ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/file_ingestion/lib/

hadoop fs -put -f idp_aif/file_ingestion/src/aif_run.py  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/file_ingestion/lib/

hadoop fs -put -f idp_aif/file_ingestion/conf/${ENV}/*   ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/file_ingestion/conf/

hadoop fs -put -f idp_aif/pre_processing/*   ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/pre_processing/

hadoop fs -put -f idp_aif/post_processing/*   ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/post_processing/

####################File export deployment###################################################

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/file_export/lib/*

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/file_export/conf/*

hadoop fs -put -f idp_aif/file_export/src.zip   ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/file_export/lib/

hadoop fs -put -f idp_aif/file_export/src/aif_run.py  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/file_export/lib/

hadoop fs -put -f idp_aif/file_export/conf/${ENV}/*   ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/file_export/conf/

##################Deployment steps for ${ENV} AIF SQL ingestion#############################

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/sql/lib/*

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/sql/conf/*

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/sql/bin/*

hadoop fs -put -f idp_aif/sql/src.zip   ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/sql/lib/

hadoop fs -put -f idp_aif/sql/src/aif_run.py  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/sql/lib/

hadoop fs -put -f idp_aif/sql/bin/*  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/sql/bin/

hadoop fs -put -f idp_aif/sql/conf/${ENV}/*  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/sql/conf/


####################DB2 ingestion deployment###################################################

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/db2/lib/*

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/db2/conf/*

hadoop fs -put -f idp_aif/db2/src.zip   ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/db2/lib/

hadoop fs -put -f idp_aif/db2/src/aif_run.py  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/db2/lib/

hadoop fs -put -f idp_aif/db2/conf/${ENV}/*   ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/db2/conf/

####################Postgres ingestion deployment###################################################

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/postgres/lib/*

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/postgres/conf/*

hadoop fs -put -f idp_aif/postgres/src.zip   ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/postgres/lib/

hadoop fs -put -f idp_aif/postgres/src/aif_run.py  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/postgres/lib/

hadoop fs -put -f idp_aif/postgres/conf/${ENV}/*   ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/postgres/conf/

####################API ingestion deployment###################################################

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/api/lib/*

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/api/conf/*

hadoop fs -put -f idp_aif/api/src.zip   ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/api/lib/

hadoop fs -put -f idp_aif/api/src/aif_run.py  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/api/lib/

hadoop fs -put -f idp_aif/api/conf/${ENV}/*   ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/api/conf/


####################ORACLE ingestion deployment###################################################

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/oracle/lib/*

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/oracle/conf/*

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/oracle/bin/*

hadoop fs -put -f idp_aif/oracle/src.zip   ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/oracle/lib/

hadoop fs -put -f idp_aif/oracle/src/aif_run.py  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/oracle/lib/

hadoop fs -put -f idp_aif/oracle/bin/*   ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/oracle/bin/

hadoop fs -put -f idp_aif/oracle/conf/${ENV}/*   ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/oracle/conf/

####################Azure Blob deployment###################################################

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/azure_blob/lib/*

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/azure_blob/conf/*

hadoop fs -put -f idp_aif/azure_blob/src.zip   ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/azure_blob/lib/

hadoop fs -put -f idp_aif/azure_blob/src/aif_run.py  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/azure_blob/lib/

hadoop fs -put -f idp_aif/azure_blob/conf/${ENV}/*   ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/azure_blob/conf/

####################Adhoc scripts deployment###################################################

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/adhoc_scripts/*

hadoop fs -put -f idp_aif/deploy/adhoc_scripts/${ENV}/$date/*  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/adhoc_scripts/


####################Util scripts deployment###################################################

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/utils/*

hadoop fs -put -f idp_aif/utils/*  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/utils/

####################DB2_EXPORT deployment###################################################

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/db2_export/lib/*

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/db2_export/conf/*

hadoop fs -put -f idp_aif/db2_export/src.zip   ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/db2_export/lib/

hadoop fs -put -f idp_aif/db2_export/src/aif_run.py  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/db2_export/lib/

hadoop fs -put -f idp_aif/db2_export/conf/${ENV}/*   ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/db2_export/conf/

####################STREAM deployment###################################################

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/stream/lib/*

hadoop fs -rm -r  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/stream/conf/*

hadoop fs -put -f idp_aif/stream/src.zip   ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/stream/lib/

hadoop fs -put -f idp_aif/stream/src/aif_stream.py  ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/stream/lib/

hadoop fs -put -f idp_aif/stream/conf/${ENV}/*   ${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/stream/conf/

#####################Deployment Steps end here#########################################