#!/usr/bin/env bash
set -euo pipefail

if [[ -z "${DUMP_CONFIG_DIR:-}" ]]; then
  echo "::error::DUMP_CONFIG_DIR must contain the prepared full-environment configuration."
  exit 1
fi

effective_warehouse_id="${WAREHOUSE_ID_INPUT:-${ABAC_WAREHOUSE_ID:-}}"
args=()
case "${VERBOSE:-false}" in
  true) args+=(--verbose) ;;
  false) ;;
  *) echo "::error::VERBOSE must be true or false."; exit 1 ;;
esac
args+=(--settings-file "$SETTINGS_FILE" dump --config-dir "$DUMP_CONFIG_DIR")
if [[ -n "$effective_warehouse_id" ]]; then
  args+=(--warehouse-id "$effective_warehouse_id")
fi

abac "${args[@]}"
