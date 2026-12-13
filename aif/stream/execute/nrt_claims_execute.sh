#!/bin/bash

# Check for required input arguments
if [[ $# -ne 2 ]]; then
  echo "Usage: $0 <AZURE_STORAGE> <ENV>"
  exit 1
fi

AZURE_STORAGE=$1
ENV=$2
mail_list="IDP_Monitoring@allianz.com.au,aravindan.shanmugam@allianz.com.au,siva.vutla@allianz.com.au"
Job="NRT_CLAIMS_STREAMING"

# Define paths
stream_base_path="${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/stream/lib"
stream_conf_path="${AZURE_STORAGE}/opt/apps/${ENV}/idp_aif/stream/conf/${ENV}"

# Run the Spark job
spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --conf spark.yarn.appMasterEnv.HADOOP_USER_NAME=sys_hdp_gi_prod \
  --conf spark.yarn.maxAppAttempts=0 \
  --driver-memory 8G \
  --executor-memory 8G \
  --conf spark.driver.memoryOverhead=2G \
  --conf spark.executor.memoryOverhead=6G \
  --conf spark.dynamicAllocation.enabled=true \
  --conf spark.dynamicAllocation.minExecutors=1 \
  --conf spark.dynamicAllocation.maxExecutors=100 \
  --driver-cores 2 \
  --executor-cores 3 \
  --py-files "${stream_base_path}/src.zip" \
  --files "${stream_conf_path}/connection_nrt.yaml,\
${stream_conf_path}/nrt_schema.dic,\
${stream_conf_path}/${ENV}_nrt_kafka_server.properties,\
${stream_base_path}/aif_stream.py" \
  aif_stream.py \
  --env "${ENV}" \
  --conf_file connection_nrt.yaml \
  --source_system NRT_CLAIMS \
  --mode yarn \
  --queue root.production.others

# Capture exit code
status=$?

# Email notification if the Spark job fails
if [[ $status -ne 0 ]]; then
  (
    echo "From: idp_cloud@allianz.com.au"
    echo "To: ${mail_list}"
    echo "Content-Type: text/html"
    echo "MIME-Version: 1.0"
    echo "Subject: NRT Claims Streaming: $Job execution in ${ENV^^} - Failed"
    echo ""
    echo "Hi All,<p>"
    echo "Execution of <strong>$Job</strong> in <strong>${ENV}</strong> has <strong><font color=\"red\">Failed</font></strong> at <strong>$(date)</strong>.<p>"
    echo "Please check the YARN logs for further investigation.<p>"
    echo "Thanks & Regards,<br>"
    echo "IDP Team."
  ) | sendmail -t
fi
