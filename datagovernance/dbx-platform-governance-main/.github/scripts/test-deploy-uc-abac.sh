#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/../.."

abac() {
  printf '%s\n' "$@"
}
export -f abac

export SETTINGS_FILE=settings/dev/core.yml
export CATALOG_NAME=core
export ABAC_CONFIG_DIR=.uc-abac-deploy/dev-core
export ABAC_WAREHOUSE_ID=fallback-warehouse
export WAREHOUSE_ID_INPUT=''
export TAG_ASSIGNMENT_SCOPES_INPUT=''
export TAG_MANAGEMENT_SCOPES_INPUT=''
export PRIVILEGE_MANAGEMENT_SCOPES_INPUT=''
export SECURABLE_MODIFICATION_SCOPES_INPUT=''
export SECURABLE_CREATION_SCOPES_INPUT=''
export POLICY_DELETION_SCOPES_INPUT=''

preview="$(DRY_RUN=true bash .github/scripts/deploy-uc-abac.sh)"
deploy="$(DRY_RUN=false bash .github/scripts/deploy-uc-abac.sh)"
expected="$(printf '%s\n' --settings-file "$SETTINGS_FILE" deploy \
  --config-dir "$ABAC_CONFIG_DIR" --force --warehouse-id fallback-warehouse)"
[[ "$deploy" == "$expected" ]]
[[ "$preview" == "$expected"$'\n--dry-run' ]]
echo "PASS: preview is read-only; deployment applies only the selected catalog."

without_warehouse="$(DRY_RUN=true ABAC_WAREHOUSE_ID='' bash .github/scripts/deploy-uc-abac.sh)"
expected="$(printf '%s\n' --settings-file "$SETTINGS_FILE" deploy \
  --config-dir "$ABAC_CONFIG_DIR" --force --dry-run)"
[[ "$without_warehouse" == "$expected" ]]
echo "PASS: blank warehouse overrides defer to the settings file."

without_warehouse_deploy="$(DRY_RUN=false ABAC_WAREHOUSE_ID='' bash .github/scripts/deploy-uc-abac.sh)"
expected_deploy="$(printf '%s\n' --settings-file "$SETTINGS_FILE" deploy \
  --config-dir "$ABAC_CONFIG_DIR" --force)"
[[ "$without_warehouse_deploy" == "$expected_deploy" ]]
echo "PASS: deployment inherits the settings warehouse when overrides are blank."

without_overrides="$(
  unset ABAC_WAREHOUSE_ID WAREHOUSE_ID_INPUT TAG_ASSIGNMENT_SCOPES_INPUT TAG_MANAGEMENT_SCOPES_INPUT
  unset PRIVILEGE_MANAGEMENT_SCOPES_INPUT SECURABLE_MODIFICATION_SCOPES_INPUT
  unset SECURABLE_CREATION_SCOPES_INPUT POLICY_DELETION_SCOPES_INPUT
  DRY_RUN=true bash .github/scripts/deploy-uc-abac.sh
)"
[[ "$without_overrides" == "$expected" ]]
echo "PASS: absent optional inputs inherit the merged settings."

export WAREHOUSE_ID_INPUT=override-warehouse
export TAG_ASSIGNMENT_SCOPES_INPUT=' core.finance.*, core.customer.* '
export TAG_MANAGEMENT_SCOPES_INPUT='core.finance.*'
export PRIVILEGE_MANAGEMENT_SCOPES_INPUT='core.customer.orders.*'
export SECURABLE_MODIFICATION_SCOPES_INPUT='core.finance.*'
export SECURABLE_CREATION_SCOPES_INPUT='core.customer.*'
export POLICY_DELETION_SCOPES_INPUT='core.finance.*'
scoped="$(DRY_RUN=true bash .github/scripts/deploy-uc-abac.sh)"
expected="$(printf '%s\n' --settings-file "$SETTINGS_FILE" deploy \
  --config-dir "$ABAC_CONFIG_DIR" --force --warehouse-id override-warehouse \
  --tag-assignment-scopes 'core.finance.*,core.customer.*' --tag-management-scopes 'core.finance.*' \
  --privilege-management-scopes 'core.customer.orders.*' --securable-modification-scopes 'core.finance.*' \
  --securable-creation-scopes 'core.customer.*' --policy-deletion-scopes 'core.finance.*' --dry-run)"
[[ "$scoped" == "$expected" ]]
echo "PASS: preview forwards warehouse and nested scopes within the selected catalog."

scoped_deploy="$(DRY_RUN=false bash .github/scripts/deploy-uc-abac.sh)"
[[ "$scoped_deploy" == "${expected%$'\n--dry-run'}" ]]
echo "PASS: deployment forwards warehouse and catalog-scoped overrides."

failed_deploy="$(
  abac() { printf '%s\n' "$@"; return 7; }
  export -f abac
  if DRY_RUN=false bash .github/scripts/deploy-uc-abac.sh; then exit 1; fi
)"
[[ "$failed_deploy" != *$'\ndump\n'* ]]
echo "PASS: deployment script no longer runs a dump."

if output="$(DRY_RUN=invalid bash .github/scripts/deploy-uc-abac.sh 2>&1)"; then
  echo "FAIL: invalid dry-run value was accepted."
  exit 1
fi
[[ "$output" == '::error::DRY_RUN must be true or false.' ]]

for key in TAG_ASSIGNMENT TAG_MANAGEMENT PRIVILEGE_MANAGEMENT SECURABLE_MODIFICATION SECURABLE_CREATION POLICY_DELETION; do
  for invalid in 'idp.*' 'core_other.*' 'core.*,idp.*' 'core' 'core.*;echo unsafe' 'core.*,' 'core.*,,core.finance.*'; do
    variable="${key}_SCOPES_INPUT"
    if output="$(export "$variable=$invalid"; DRY_RUN=true bash .github/scripts/deploy-uc-abac.sh 2>&1)"; then
      echo "FAIL: $variable accepted invalid scope: $invalid"
      exit 1
    fi
    [[ "$output" == ::error::Invalid* ]]
  done
done
echo "PASS: every scope override rejects other catalogs, catalog nodes and invalid patterns."

if output="$(CATALOG_NAME='' DRY_RUN=true bash .github/scripts/deploy-uc-abac.sh 2>&1)"; then
  echo "FAIL: missing catalog name was accepted."
  exit 1
fi
[[ "$output" == ::error::CATALOG_NAME* ]]
echo "PASS: deployment requires the prepared catalog identity."
