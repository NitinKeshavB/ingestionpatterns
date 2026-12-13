#!/bin/bash
#kinit -kt /hdp_conf/keytabs/prod/sys_hdp_wc_prod.keytab -V sys_hdp_wc_prod
# Preprocess script for ARM Polisy Diagnostics files
# Removes backslash characters from source CSV files and uploads to ABFS landing zone
# usage: ./arm_polisy_diag_preprocess_<env>.sh prod /path/to/arm_inc_polisy_diag_files.csv /path/to/storage.properties [Y|N]
#        reprocess: Y=upload all files (default), N=skip files already in ABFS

env=${1}
csv_config=${2}         # path to arm_inc_polisy_diag_files.csv
storage_prop_file=$3
reprocess=${4:-N}       # Y=reprocess all, N=skip existing files in ABFS (default)

# Parse storage properties file: converts dot-separated keys to underscores
# and sets them as shell variables (e.g. storage.prod -> storage_prod=abfs://...)
while IFS='=' read -r key1 value1
do
  key1=$(echo $key1 | tr '.' '_')
  eval ${key1}=\${value1}
done < "$storage_prop_file"

storagefs_key=storage_$(echo "$env" | tr '[:upper:]' '[:lower:]')
storagefs=${!storagefs_key}

echo "env=${env}, csv_config=${csv_config}, storagefs=${storagefs}, reprocess=${reprocess}"
echo "Start arm_polisy_diag_preprocess_${env}.sh."

process_file() {
  local local_dir="${1}"
  local source_table="${2}"
  local source_db="${3}"  # HDFS path from CSV config col 14, e.g. /data/prod/gi/staging/...
  local abfs_land_path="${storagefs}${source_db}"
  local file_pattern="${local_dir}${source_table}*"  # for display only

  echo "source_table=${source_table}, local_dir=${local_dir}"
  echo "Searching for files: ${file_pattern}"
  echo "ABFS landing path: ${abfs_land_path}"

  # Use array to safely handle paths containing spaces
  matched_files=( "${local_dir}${source_table}"* )

  if [ -e "${matched_files[0]}" ]; then
    for src_file in "${matched_files[@]}"; do
      echo "Processing: ${src_file}"

      # If reprocess=N, skip file if it already exists in ABFS
      if [[ "${reprocess}" == "N" || "${reprocess}" == "n" ]]; then
        hdfs dfs -test -e "${abfs_land_path}/$(basename "${src_file}")"
        if [ $? -eq 0 ]; then
          echo "SKIP: ${abfs_land_path}/$(basename "${src_file}") already exists (reprocess=N)"
          echo
          continue
        fi
      fi

      # Step 1: Copy from MQFTE to a local temp file.
      #         Replace non-alphanumeric characters in BATCH_KEY (chars 22-38) with '-',
      #         then remove any remaining backslash characters from the rest of the line.
      tmpfile=$(mktemp)
      awk 'BEGIN{OFS=""} NR==1{print; next} {
        prefix   = substr($0, 1, 21)
        batchkey = substr($0, 22, 16)
        suffix   = substr($0, 38)
        gsub(/[^a-zA-Z0-9]/, "-", batchkey)
        gsub(/\\/, "", suffix)
        print prefix, batchkey, suffix
      }' "${src_file}" > "${tmpfile}"
      if [ $? -ne 0 ]; then
        echo "ERROR: awk processing failed for ${src_file}"
        rm -f "${tmpfile}"
        exit 1
      fi

      # Step 2: Remove the file from ABFS landing path if it already exists
      hdfs dfs -rm -f "${abfs_land_path}/$(basename "${src_file}")"

      # Step 3: Upload cleaned temp file to ABFS landing path, then remove temp file
      hdfs dfs -put "${tmpfile}" "${abfs_land_path}/$(basename "${src_file}")"
      hdfs_rc=$?
      rm -f "${tmpfile}"

      if [ ${hdfs_rc} -eq 0 ]; then
        echo "Done: ${src_file} -> ${abfs_land_path}/"
      else
        echo "ERROR: hdfs put failed for ${src_file} (exit code ${hdfs_rc})"
        exit 1
      fi
      echo
    done
  else
    echo "WARNING: Source file not found for pattern: ${file_pattern} - skipping."
  fi
}

# Read CSV config: skip header row, extract local_dir (col 11), source_db (col 14), source_table (col 16)
while IFS=',' read -r local_dir source_db source_table; do
  [ -z "${local_dir}" ] && continue
  process_file "${local_dir}" "${source_table}" "${source_db}"
done < <(awk -F',' 'NR>1 {print $11","$14","$16}' "${csv_config}")

echo "Finish arm_polisy_diag_preprocess_${env}.sh successfully."
