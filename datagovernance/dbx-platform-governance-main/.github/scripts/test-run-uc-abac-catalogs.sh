#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/../.."
export TEST_LOG="$(mktemp)"
trap 'rm -f -- "$TEST_LOG"' EXIT

python() {
  local catalog='' discover=false dump=false arg
  for ((i = 1; i <= $#; i++)); do
    arg="${!i}"
    if [[ "$arg" == --catalog ]]; then
      ((i += 1))
      catalog="${!i}"
    elif [[ "$arg" == --discover-schemas ]]; then
      discover=true
    elif [[ "$arg" == --dump-config-dir ]]; then
      dump=true
    fi
  done
  printf 'stage:%s:%s:%s\n' "$catalog" "$discover" "$dump" >> "$TEST_LOG"
  if [[ "${FAIL_STAGE:-}" == "$catalog" ]]; then return 7; fi
  printf 'CATALOG_NAME=%s_catalog\r\n' "$catalog" > "$GITHUB_ENV"
}
abac() {
  printf 'abac:%s\n' "$*" >> "$TEST_LOG"
  if [[ "${FAIL_ABAC:-false}" == true ]]; then return 8; fi
}
export -f python abac
export TARGET_ENVIRONMENT=dev WAREHOUSE_ID_INPUT='' ABAC_WAREHOUSE_ID='' VERBOSE=false

bash .github/scripts/run-uc-abac-catalogs.sh validate
mapfile -t lines < "$TEST_LOG"
[[ ${#lines[@]} -eq 6 ]]
[[ "${lines[0]}" == stage:core:false:false && "${lines[1]}" == *' validate '* ]]
[[ "${lines[2]}" == stage:idp:false:false && "${lines[3]}" == *' validate '* ]]
[[ "${lines[4]}" == stage:default:false:false && "${lines[5]}" == *' validate '* ]]
echo "PASS: validation stages each configured catalog in dependency order."

: > "$TEST_LOG"
bash .github/scripts/run-uc-abac-catalogs.sh preview
mapfile -t lines < "$TEST_LOG"
[[ ${#lines[@]} -eq 6 ]]
[[ "${lines[0]}" == stage:core:true:false && "${lines[1]}" == *' --dry-run' ]]
[[ "${lines[2]}" == stage:idp:true:false && "${lines[3]}" == *' --dry-run' ]]
[[ "${lines[4]}" == stage:default:true:false && "${lines[5]}" == *' --dry-run' ]]
echo "PASS: preview discovers schemas and is read-only for every catalog."

: > "$TEST_LOG"
TARGET_ENVIRONMENT=prod-default bash .github/scripts/run-uc-abac-catalogs.sh deploy
mapfile -t lines < "$TEST_LOG"
[[ ${#lines[@]} -eq 4 ]]
[[ "${lines[0]}" == stage:core:true:false && "${lines[1]}" != *'--dry-run'* ]]
[[ "${lines[2]}" == stage:idp:true:false && "${lines[3]}" != *'--dry-run'* ]]
echo "PASS: deployment uses configured catalogs only, with core before IDP."

: > "$TEST_LOG"
TARGET_ENVIRONMENT=prod-analytics bash .github/scripts/run-uc-abac-catalogs.sh dump
mapfile -t lines < "$TEST_LOG"
[[ ${#lines[@]} -eq 2 ]]
[[ "${lines[0]}" == stage:default:false:true && "${lines[1]}" == *' dump '* ]]
echo "PASS: one full-environment dump works without a core catalog."

: > "$TEST_LOG"
if FAIL_STAGE=idp bash .github/scripts/run-uc-abac-catalogs.sh deploy; then
  echo "FAIL: a staging error was ignored."
  exit 1
fi
[[ "$(grep -c '^stage:' "$TEST_LOG")" -eq 2 ]]
echo "PASS: catalog errors stop subsequent deployments."

if ABAC_TAG_ASSIGNMENT_SCOPES='other.*' bash .github/scripts/run-uc-abac-catalogs.sh preview; then
  echo "FAIL: an environment scope override was accepted."
  exit 1
fi
if TARGET_ENVIRONMENT=unknown bash .github/scripts/run-uc-abac-catalogs.sh preview; then
  echo "FAIL: an environment without configured catalogs was accepted."
  exit 1
fi
if FAIL_ABAC=true bash .github/scripts/run-uc-abac-catalogs.sh preview; then
  echo "FAIL: a failed preview was ignored."
  exit 1
fi
echo "PASS: overrides, missing catalogs and preview failures fail closed."
