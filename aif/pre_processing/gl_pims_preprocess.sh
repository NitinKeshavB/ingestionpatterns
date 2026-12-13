#!/bin/bash
env=$1
if [ -z "$env" ]; then
  echo "Usage: $0 <env>"
  exit 1
fi
echo "$env"

ABFS_ROOT="abfs://storagefs@idpdl${env}1.dfs.core.windows.net"
SOURCE_DIR="/mqfte_share/${env}/ltc/feeds/input/PIMS/GL_Daily"

case "$env" in
  uat) REF_FOLDER="u_gi_land_reference" ;;
  prod) REF_FOLDER="p_gi_land_reference" ;;
  *) echo "Invalid environment: $env. Supported: uat, prod"; exit 1 ;;
esac

TARGET_DIR="${ABFS_ROOT}/data/${env}/gi/staging/retention/land/${REF_FOLDER}/ctp/GL"

HEADER="Policy_Year,Claim_Number,Date_Of_Accident,Transaction_Date,Company_Number,Branch,Premium_Class,Sharing,Sequence_Number,Payment_Code,Transaction_Type,Payee_Name,Status,GST,ITC,DAM,PYG,Gross_Amount,Estimate_Movement,Withholding_Tax"

# Check source exists (local filesystem)
if [ ! -d "$SOURCE_DIR" ]; then
  echo "Source directory $SOURCE_DIR does not exist."
  exit 1
fi

# Ensure target exists
hadoop fs -test -d "$TARGET_DIR"
if [ $? -ne 0 ]; then
  echo "Target directory $TARGET_DIR does not exist. Creating it."
  hadoop fs -mkdir -p "$TARGET_DIR"
fi

# Process CSVs
csv_files=$(ls "$SOURCE_DIR"/*.csv 2>/dev/null)
if [ -z "$csv_files" ]; then
  echo "No CSV files found in $SOURCE_DIR."
  exit 0
fi

for file in $csv_files; do
  echo "Processing $file..."
  temp_local=$(mktemp) || { echo "mktemp failed"; exit 1; }

  echo "$HEADER" > "$temp_local"
  cat "$file" | tail -n +3 >> "$temp_local"

  hadoop fs -put -f "$temp_local" "$TARGET_DIR/$(basename "$file")"
  if [ $? -eq 0 ]; then
    echo "Successfully uploaded to $TARGET_DIR. Deleting local file..."
    rm -f "$file"
    if [ $? -eq 0 ]; then
      echo "Successfully deleted $file"
    else
      echo "WARNING: Failed to delete $file (permission denied?)"
    fi
  else
    echo "ERROR: Failed to upload $file to ABFS"
  fi
  rm -f "$temp_local"

  echo "Processed and copied to $TARGET_DIR"
done

echo "Done."