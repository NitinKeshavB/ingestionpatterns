#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/../.."

abac() {
  printf '%s\n' "$@"
}
export -f abac

export SETTINGS_FILE=settings/dev/core.yml
export DUMP_CONFIG_DIR=.uc-abac-deploy/dev-dump
export ABAC_WAREHOUSE_ID=fallback-warehouse
export WAREHOUSE_ID_INPUT=''
export VERBOSE=false

fallback="$(bash .github/scripts/dump-uc-abac.sh)"
expected="$(printf '%s\n' --settings-file "$SETTINGS_FILE" dump \
  --config-dir "$DUMP_CONFIG_DIR" --warehouse-id fallback-warehouse)"
[[ "$fallback" == "$expected" ]]
echo "PASS: dump defaults to non-verbose logging and uses the configured warehouse fallback."

verbose="$(VERBOSE=true bash .github/scripts/dump-uc-abac.sh)"
verbose_expected="$(printf '%s\n' --verbose --settings-file "$SETTINGS_FILE" dump \
  --config-dir "$DUMP_CONFIG_DIR" --warehouse-id fallback-warehouse)"
[[ "$verbose" == "$verbose_expected" ]]
echo "PASS: the verbose option enables verbose logging."

override="$(WAREHOUSE_ID_INPUT=override-warehouse bash .github/scripts/dump-uc-abac.sh)"
expected="$(printf '%s\n' --settings-file "$SETTINGS_FILE" dump \
  --config-dir "$DUMP_CONFIG_DIR" --warehouse-id override-warehouse)"
[[ "$override" == "$expected" ]]
echo "PASS: dump forwards the workflow warehouse override."

without_warehouse="$(ABAC_WAREHOUSE_ID='' bash .github/scripts/dump-uc-abac.sh)"
expected="$(printf '%s\n' --settings-file "$SETTINGS_FILE" dump \
  --config-dir "$DUMP_CONFIG_DIR")"
[[ "$without_warehouse" == "$expected" ]]
echo "PASS: dump leaves warehouse selection to the settings file when no override is set."

if output="$(DUMP_CONFIG_DIR='' bash .github/scripts/dump-uc-abac.sh 2>&1)"; then
  echo "FAIL: dump was accepted without a staged configuration."
  exit 1
fi
[[ "$output" == ::error::DUMP_CONFIG_DIR* ]]
echo "PASS: dump requires the prepared full-environment configuration."

if output="$(VERBOSE=invalid bash .github/scripts/dump-uc-abac.sh 2>&1)"; then
  echo "FAIL: invalid verbose option was accepted."
  exit 1
fi
[[ "$output" == '::error::VERBOSE must be true or false.' ]]
echo "PASS: invalid verbose input is rejected."

if output="$(
  abac() { printf '%s\n' "$@"; return 7; }
  export -f abac
  ABAC_WAREHOUSE_ID='' bash .github/scripts/dump-uc-abac.sh
)"; then
  echo "FAIL: dump failure was ignored."
  exit 1
fi
[[ "$output" == "$expected" ]]
echo "PASS: dump command failures propagate."
