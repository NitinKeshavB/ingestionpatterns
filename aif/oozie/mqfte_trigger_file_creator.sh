#!/bin/bash
set -x
if [ "$#" -ne 4 ]; then
    echo "Usage: $0 <project> <foldername> <date> <mqfte_path>"
    exit 1
fi

project=$1
foldername=$2
date=$(date +%F)
mqfte_path=$4

trigger_filename="${project}_input_${foldername}_${date}.trigger"
full_mqfte_path="${mqfte_path}/${trigger_filename}"

echo "This is a new file in mqfte" > "$full_mqfte_path"
echo "Trigger file '$full_mqfte_path' has been created successfully in mqfte."
