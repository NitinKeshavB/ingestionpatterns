#!/usr/bin/env bash
set -euo pipefail

add_scope_arg() {
  local flag="$1"
  local value="$2"
  value="${value//[[:space:]]/}"
  if [[ -n "$value" ]]; then
    local pattern="${CATALOG_NAME}(\.[A-Za-z0-9_-]+)*\.\*"
    if [[ ! "$value" =~ ^${pattern}(,${pattern})*$ ]]; then
      echo "::error::Invalid value for --$flag: $value (expected $CATALOG_NAME.* or $CATALOG_NAME.<schema>.*)"
      exit 1
    fi
    args+=("--$flag" "$value")
  fi
}

if [[ ! "${CATALOG_NAME:-}" =~ ^[A-Za-z0-9_-]+$ ]]; then
  echo "::error::CATALOG_NAME must be set by the catalog configuration preparation step."
  exit 1
fi

args=(--settings-file "$SETTINGS_FILE" deploy
  --config-dir "$ABAC_CONFIG_DIR"
  --force)

effective_warehouse_id="${WAREHOUSE_ID_INPUT:-${ABAC_WAREHOUSE_ID:-}}"
if [[ -n "$effective_warehouse_id" ]]; then
  args+=(--warehouse-id "$effective_warehouse_id")
fi

add_scope_arg tag-assignment-scopes "${TAG_ASSIGNMENT_SCOPES_INPUT:-}"
add_scope_arg tag-management-scopes "${TAG_MANAGEMENT_SCOPES_INPUT:-}"
add_scope_arg privilege-management-scopes "${PRIVILEGE_MANAGEMENT_SCOPES_INPUT:-}"
add_scope_arg securable-modification-scopes "${SECURABLE_MODIFICATION_SCOPES_INPUT:-}"
add_scope_arg securable-creation-scopes "${SECURABLE_CREATION_SCOPES_INPUT:-}"
add_scope_arg policy-deletion-scopes "${POLICY_DELETION_SCOPES_INPUT:-}"

case "$DRY_RUN" in
  true) args+=(--dry-run) ;;
  false) ;;
  *) echo "::error::DRY_RUN must be true or false."; exit 1 ;;
esac
abac "${args[@]}"
