#!/usr/bin/env bash
set -euo pipefail

phase="${1:-}"
case "$phase" in
  validate|preview|deploy|dump) ;;
  *) echo "::error::Expected phase: validate, preview, deploy or dump."; exit 1 ;;
esac
if [[ ! "${TARGET_ENVIRONMENT:-}" =~ ^[a-z0-9_-]+$ ]]; then
  echo "::error::Invalid target environment."
  exit 1
fi

for name in $(compgen -e); do
  case "$name" in
    ABAC_*_SCOPES|UC_ABAC_*_SCOPES|*_SCOPES_INPUT)
      if [[ -n "${!name}" ]]; then
        echo "::error::$name is not supported; configure catalog scopes in settings instead."
        exit 1
      fi
      ;;
  esac
done

catalogs=()
for catalog in core idp default; do
  if [[ -f "settings/$TARGET_ENVIRONMENT/$catalog.yml" ]]; then
    catalogs+=("$catalog")
  fi
done
if [[ ${#catalogs[@]} -eq 0 ]]; then
  echo "::error::No configured core, idp or default catalogs for $TARGET_ENVIRONMENT."
  exit 1
fi

catalog_env="$(mktemp)"
trap 'rm -f -- "$catalog_env"' EXIT

for catalog in "${catalogs[@]}"; do
  export SETTINGS_FILE=".uc-abac-deploy/$TARGET_ENVIRONMENT-$catalog-settings.yml"
  export ABAC_CONFIG_DIR=".uc-abac-deploy/$TARGET_ENVIRONMENT-$catalog"
  args=(--target-environment "$TARGET_ENVIRONMENT" --catalog "$catalog"
    --config-dir "$ABAC_CONFIG_DIR" --settings-file "$SETTINGS_FILE")
  case "$phase" in
    preview|deploy) args+=(--discover-schemas) ;;
    dump)
      export DUMP_CONFIG_DIR=".uc-abac-deploy/$TARGET_ENVIRONMENT-dump"
      args+=(--dump-config-dir "$DUMP_CONFIG_DIR")
      ;;
  esac

  : > "$catalog_env"
  GITHUB_ENV="$catalog_env" python scripts/uc_abac_config.py "${args[@]}"
  if ! IFS='=' read -r key CATALOG_NAME < "$catalog_env"; then
    echo "::error::Catalog staging did not return a valid catalog name."
    exit 1
  fi
  CATALOG_NAME="${CATALOG_NAME%$'\r'}"
  if [[ "$key" != CATALOG_NAME || ! "$CATALOG_NAME" =~ ^[A-Za-z0-9_-]+$ ]]; then
    echo "::error::Catalog staging did not return a valid catalog name."
    exit 1
  fi
  export CATALOG_NAME

  case "$phase" in
    validate) abac --settings-file "$SETTINGS_FILE" validate --config-dir "$ABAC_CONFIG_DIR" ;;
    preview) DRY_RUN=true bash .github/scripts/deploy-uc-abac.sh ;;
    deploy) DRY_RUN=false bash .github/scripts/deploy-uc-abac.sh ;;
    dump) bash .github/scripts/dump-uc-abac.sh; break ;;
  esac
done
