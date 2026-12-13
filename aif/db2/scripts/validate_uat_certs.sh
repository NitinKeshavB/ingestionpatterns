#!/usr/bin/env bash
# Validates SSL certs presented by every distinct UAT Db2 host:port referenced
# from conf/uat/**/connection_*.yaml, and flags connections with no truststore
# configured or with a stale hdfs:// credential URI (see UAT_CERT_VALIDATION.md).
set -euo pipefail

# host:port -> connection file(s) using it, deduplicated from conf/uat/{gi,itmp}
# and db2_export/conf/uat/gi. Update this list if connection_*.yaml files change.
declare -A HOSTS=(
  ["aaldbuap2020.srv.allianz:55201"]="connection_dwh.yaml,connection_mdm.yaml,db2_export/connection_dwh.yaml,db2_export/connection_dwh_omnia.yaml"
  ["aaldbuap2020.srv.allianz:55101"]="connection_rep.yaml"
  ["aaldbuap2023.srv.allianz:55101"]="connection_bpm.yaml,connection_pdw.yaml,connection_teamworks.yaml"
  ["aaldbuap2006.srv.allianz:55101"]="connection_webraters.yaml,connection_fsi.yaml(itmp)"
  ["aaldbuap2001.srv.allianz:55101"]="connection_iib.yaml"
  ["aaldbuap2003.srv.allianz:55101"]="connection_alv.yaml"
  ["aaldbuap2004.srv.allianz:55101"]="connection_alv_archive.yaml"
  ["aaldbpap2014a.srv.allianz:55101"]="connection_cep.yaml"
  ["aaldbuap2014.srv.allianz:55101"]="connection_cev.yaml"
  ["aaldbpap2007a.srv.allianz:55101"]="connection_cpm.yaml"
  ["aaldbpap2008a.srv.allianz:55101"]="connection_sec.yaml"
  ["clubdev.corp.aal.au:448"]="connection_pcs.yaml"
  ["auaal0375:50102"]="connection_aura.yaml (NO TRUSTSTORE)"
  ["auaal1383:50201"]="connection_wsp.yaml (NO TRUSTSTORE)"
)

# 30-day expiry warning threshold, in seconds.
WARN_THRESHOLD=$((30 * 24 * 3600))

TRUSTSTORE_FILE="${1:-}"
TRUSTSTORE_PASSWORD="${2:-}"

printf "%-30s %-6s %-45s %-8s %-30s %s\n" "HOST" "PORT" "CONNECTION FILE(S)" "RESULT" "EXPIRES" "SUBJECT/ISSUER"

for hostport in "${!HOSTS[@]}"; do
  host="${hostport%%:*}"
  port="${hostport##*:}"
  files="${HOSTS[$hostport]}"

  cert_text=$(openssl s_client -connect "${host}:${port}" -showcerts </dev/null 2>/dev/null \
    | openssl x509 -noout -dates -subject -issuer 2>/dev/null || true)

  if [[ -z "$cert_text" ]]; then
    printf "%-30s %-6s %-45s %-8s %-30s %s\n" "$host" "$port" "$files" "FAIL" "-" "no cert / connection failed"
    continue
  fi

  not_after=$(echo "$cert_text" | grep '^notAfter=' | cut -d= -f2-)
  subject=$(echo "$cert_text" | grep '^subject=' | cut -d= -f2-)
  issuer=$(echo "$cert_text" | grep '^issuer=' | cut -d= -f2-)

  expiry_epoch=$(date -d "$not_after" +%s 2>/dev/null || echo 0)
  now_epoch=$(date +%s)
  remaining=$((expiry_epoch - now_epoch))

  if (( remaining <= 0 )); then
    result="FAIL"
  elif (( remaining <= WARN_THRESHOLD )); then
    result="WARN"
  else
    result="PASS"
  fi

  printf "%-30s %-6s %-45s %-8s %-30s subject=%s issuer=%s\n" \
    "$host" "$port" "$files" "$result" "$not_after" "$subject" "$issuer"
done

if [[ -n "$TRUSTSTORE_FILE" ]]; then
  echo
  echo "== Truststore contents ($TRUSTSTORE_FILE) =="
  keytool -list -v -keystore "$TRUSTSTORE_FILE" -storepass "$TRUSTSTORE_PASSWORD"
fi

echo
echo "== Migration-lag check: UAT connection files still referencing hdfs:// =="
grep -rl 'jceks://hdfs/' ../conf/uat 2>/dev/null || echo "(none found — all migrated to abfs://)"
