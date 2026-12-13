"""Prepare catalog-isolated Declarative ABAC deployment and environment snapshots."""

from __future__ import annotations

import argparse
import copy
import os
import re
import sys
from pathlib import Path
from typing import Mapping

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
SCOPE_KEYS = (
    "tag_assignment_scopes",
    "tag_management_scopes",
    "privilege_management_scopes",
    "securable_modification_scopes",
    "securable_creation_scopes",
    "policy_deletion_scopes",
)


def _collect_definition_refs(node: object) -> list[tuple[str, dict[str, str]]]:
    if isinstance(node, dict):
        refs = []
        for key, value in node.items():
            if key == "$ref" and isinstance(value, str) and value.startswith("$defs/"):
                refs.append((value, node.get("$vars", {})))
            elif key != "$vars":
                refs.extend(_collect_definition_refs(value))
        return refs
    if isinstance(node, list):
        return [ref for value in node for ref in _collect_definition_refs(value)]
    if isinstance(node, str) and node.startswith("$defs/"):
        return [(node, {})]
    return []


def _reachable_definitions(definitions: dict, resources: dict) -> dict:
    """Keep transitive dependencies; abac rejects unreferenced definitions."""
    from abac.configs.variables import check_string_vars, substitute_in_body

    pending = list(_collect_definition_refs(resources))
    reachable: set[tuple[str, str]] = set()
    visited: set[tuple[str, tuple[tuple[str, str], ...]]] = set()
    while pending:
        ref, supplied = pending.pop()
        check_string_vars(supplied, context=ref)
        invocation = (ref, tuple(sorted(supplied.items())))
        if invocation in visited:
            continue
        visited.add(invocation)
        definition_type, separator, definition_key = ref.removeprefix("$defs/").partition("/")
        identity = (definition_type, definition_key)
        if not separator:
            continue
        body = definitions.get(definition_type, {}).get(definition_key)
        if body is None:
            continue
        reachable.add(identity)
        defaults = body.get("$vars", {}) if isinstance(body, dict) else {}
        variables = {key: value for key, value in defaults.items() if isinstance(value, str)}
        variables.update(supplied)
        pending.extend(_collect_definition_refs(substitute_in_body(body, variables)))
    return {
        definition_type: {
            key: body for key, body in entries.items() if (definition_type, key) in reachable
        }
        for definition_type, entries in definitions.items()
        if isinstance(entries, dict) and any((definition_type, key) in reachable for key in entries)
    }


def _strip_file_paths(node: object) -> object:
    if isinstance(node, dict):
        return {key: _strip_file_paths(value) for key, value in node.items() if key != "file_path"}
    if isinstance(node, list):
        return [_strip_file_paths(value) for value in node]
    return node


def stage_workspace_config(
    workspace_key: str, catalog_name: str | None = None, repo_root: Path = REPO_ROOT
) -> dict:
    from abac.configs.discovery import discover_yaml_files, load_raw_configs

    configs_root = repo_root / "configs"
    workspace_dir = configs_root / "resources" / "catalogs" / workspace_key
    if not workspace_dir.is_dir():
        raise ValueError(f"Missing catalog configuration directory: {workspace_dir}")
    paths = discover_yaml_files(configs_root / "definitions")
    paths.extend(discover_yaml_files(workspace_dir))
    definitions, resources = load_raw_configs(sorted(set(paths)))
    if catalog_name is not None:
        catalogs = resources.get("catalogs", {})
        if catalog_name not in catalogs:
            raise ValueError(f"Catalog {catalog_name!r} is not declared in {workspace_dir}")
        resources["catalogs"] = {catalog_name: catalogs[catalog_name]}
    return {
        "definitions": _strip_file_paths(_reachable_definitions(definitions, resources)),
        "resources": _strip_file_paths(resources),
    }


def normalize_scope(value: object, catalog_name: str, source: str) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{source} must be a string (empty disables the feature).")
    value = re.sub(r"\s+", "", value)
    pattern = re.escape(catalog_name) + r"(?:\.[A-Za-z0-9_-]+)*\.\*"
    if value and any(re.fullmatch(pattern, item) is None for item in value.split(",")):
        raise ValueError(
            f"{source} must use {catalog_name}.* or {catalog_name}.<schema>.* "
            "(comma-separated descendant patterns only)."
        )
    return value


def _read_settings(path: Path) -> dict:
    settings = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(settings, dict):
        raise ValueError(f"{path} must contain a settings mapping.")
    return settings


def deployment_settings(
    target_environment: str,
    catalog: str,
    environ: Mapping[str, str],
    repo_root: Path = REPO_ROOT,
) -> tuple[str, dict]:
    for label, value in (("environment", target_environment), ("catalog", catalog)):
        if re.fullmatch(r"[a-z0-9_-]+", value) is None:
            raise ValueError(f"Invalid {label}: {value!r}")
    settings_dir = repo_root / "settings" / target_environment
    common = _read_settings(settings_dir / "common.yml")
    specific = _read_settings(settings_dir / f"{catalog}.yml")
    catalog_name = specific.pop("catalog_name", None)
    if not isinstance(catalog_name, str) or re.fullmatch(r"[A-Za-z0-9_-]+", catalog_name) is None:
        raise ValueError(f"{settings_dir / f'{catalog}.yml'} must set a valid catalog_name.")
    if any(key.endswith("_scopes") for key in common):
        raise ValueError(f"{settings_dir / 'common.yml'} must not define catalog scopes.")
    if set(specific) - set(SCOPE_KEYS):
        raise ValueError(f"{settings_dir / f'{catalog}.yml'} may only define catalog_name and scopes.")
    settings = dict(common)
    for key in SCOPE_KEYS:
        settings[key] = normalize_scope(specific.get(key, ""), catalog_name, key)
        for variable in (f"ABAC_{key.upper()}", f"{key.upper()}_INPUT"):
            if variable in environ:
                normalize_scope(environ[variable], catalog_name, variable)
    return catalog_name, settings


def _expand_schema_policies(config: dict, *, discover_schemas: bool = False) -> dict:
    """Keep catalog-wide ABAC intent, but attach policies only to schemas."""
    from abac.configs import resolve_refs

    resources = resolve_refs(config["definitions"], config["resources"])
    client = None
    for catalog_name, catalog in resources.get("catalogs", {}).items():
        policies = catalog.get("policies", [])
        inherited = [policy for policy in policies if policy["type"] in ("mask", "filter")]
        if not inherited:
            continue
        catalog["policies"] = [policy for policy in policies if policy not in inherited]
        schemas = catalog.setdefault("schemas", [])
        if discover_schemas:
            from databricks.sdk import WorkspaceClient

            if client is None:
                client = WorkspaceClient()
            known = {schema["name"] for schema in schemas}
            for schema in client.schemas.list(catalog_name=catalog_name):
                if not schema.name:
                    raise ValueError(f"Schema discovery returned an unnamed schema in {catalog_name}.")
                if schema.name != "information_schema" and schema.name not in known:
                    schemas.append({"name": schema.name})
                    known.add(schema.name)
        for schema in schemas:
            if schema["name"] == "information_schema":
                continue
            attached = schema.setdefault("policies", [])
            names = {policy["name"] for policy in attached}
            for policy in inherited:
                if policy["name"] in names:
                    raise ValueError(
                        f"Duplicate inherited policy {policy['name']!r} on "
                        f"{catalog_name}.{schema['name']}."
                    )
                attached.append(copy.deepcopy(policy))
    return {"resources": resources}


def _write_staged_config(
    config_dir: Path, config: dict, *, discover_schemas: bool = False
) -> None:
    config_dir.mkdir(parents=True, exist_ok=True)
    if any(config_dir.iterdir()):
        raise ValueError(f"Configuration staging directory must be empty: {config_dir}")
    config = _expand_schema_policies(config, discover_schemas=discover_schemas)
    (config_dir / "catalog.yaml").write_text(
        yaml.safe_dump(config, sort_keys=False), encoding="utf-8"
    )


def prepare_deployment(
    target_environment: str,
    catalog: str,
    config_dir: Path,
    settings_file: Path,
    environ: Mapping[str, str],
    repo_root: Path = REPO_ROOT,
    *,
    dump_config_dir: Path | None = None,
    discover_schemas: bool = False,
) -> str:
    catalog_name, settings = deployment_settings(target_environment, catalog, environ, repo_root)
    config = stage_workspace_config(target_environment, catalog_name, repo_root)
    if settings_file.resolve().is_relative_to(config_dir.resolve()):
        raise ValueError("The generated settings file must be outside the configuration directory.")
    if dump_config_dir is not None:
        if (
            dump_config_dir.resolve().is_relative_to(config_dir.resolve())
            or config_dir.resolve().is_relative_to(dump_config_dir.resolve())
            or settings_file.resolve().is_relative_to(dump_config_dir.resolve())
        ):
            raise ValueError("Dump configuration must be separate from deployment and settings.")
        _write_staged_config(
            dump_config_dir, stage_workspace_config(target_environment, repo_root=repo_root)
        )
    _write_staged_config(config_dir, config, discover_schemas=discover_schemas)
    settings_file.parent.mkdir(parents=True, exist_ok=True)
    settings_file.write_text(yaml.safe_dump(settings, sort_keys=False), encoding="utf-8")
    return catalog_name


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target-environment", required=True)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--config-dir", type=Path, required=True)
    parser.add_argument("--settings-file", type=Path, required=True)
    parser.add_argument("--dump-config-dir", type=Path)
    parser.add_argument(
        "--discover-schemas", action="store_true",
        help="Discover live schemas for catalog-wide ABAC coverage (requires Databricks authentication).",
    )
    args = parser.parse_args()
    try:
        catalog_name = prepare_deployment(
            args.target_environment, args.catalog, args.config_dir, args.settings_file, os.environ,
            dump_config_dir=args.dump_config_dir,
            discover_schemas=args.discover_schemas,
        )
    except (ValueError, OSError, yaml.YAMLError) as exc:
        print(f"::error::{exc}", file=sys.stderr)
        raise SystemExit(1) from exc
    if github_env := os.environ.get("GITHUB_ENV"):
        with Path(github_env).open("a", encoding="utf-8") as output:
            output.write(f"CATALOG_NAME={catalog_name}\n")
    print(f"Prepared {catalog_name} only; settings: {args.settings_file}")


if __name__ == "__main__":
    main()
