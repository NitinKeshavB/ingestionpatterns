"""The ``fetch`` block on source.yaml. Secret values are names, never the secret itself."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from lakeflow_framework.connectors.base import _strings
from lakeflow_framework.connectors.secrets import pem_in_spec, secret_expr
from lakeflow_framework.support.sqlnames import IDENTIFIER


@dataclass(frozen=True)
class Fetch:
    """A validated fetch. ``keys`` are secret key names. ``options`` hold the rest."""

    connector: str
    connection_name: str
    scope: str
    keys: dict[str, str] = field(default_factory=dict)
    options: dict[str, Any] = field(default_factory=dict)

    def expression(self, name: str) -> str:
        """``secret('<scope>', '<key>')`` for one named key."""

        return secret_expr(self.scope, self.keys[name])


def parse_fetch(document: dict[str, Any], where: str, kind: str) -> tuple[Fetch | None, list[str]]:
    """Read ``fetch``. A delivery-level fetch is refused: it belongs on the source."""

    errors: list[str] = []
    deliveries = document.get("deliveries") if isinstance(document.get("deliveries"), dict) else {}
    for name, detail in deliveries.items():
        if isinstance(detail, dict) and "fetch" in detail:
            errors.append(f"{where}: fetch belongs on the source, not on delivery {name}")
    raw = document.get("fetch")
    if raw is None:
        return None, errors
    if not isinstance(raw, dict):
        errors.append(f"{where}: fetch must be a mapping")
        return None, errors
    name = str(raw.get("connector") or "").strip()
    if not name:
        errors.append(f"{where}: fetch.connector is required")
        return None, errors
    from lakeflow_framework.connectors.registry import get_connector

    try:
        connector = get_connector(name)
    except KeyError:
        errors.append(f"{where}: fetch.connector {name} is not registered")
        return None, errors
    if connector.source_kind != kind:
        errors.append(f"{where}: fetch.connector {name} is for a {connector.source_kind} source")
    errors.extend(connector.validate(raw, where))
    if errors:
        return None, errors
    secrets = raw.get("secrets") if isinstance(raw.get("secrets"), dict) else {}
    keys = secrets.get("keys") if isinstance(secrets.get("keys"), dict) else {}
    options = {
        key: value
        for key, value in raw.items()
        if key not in {"connector", "connection_name", "secrets"}
    }
    return (
        Fetch(
            name,
            str(raw.get("connection_name") or ""),
            str(secrets.get("scope") or ""),
            {str(key): str(value) for key, value in keys.items()},
            options,
        ),
        [],
    )


def require_scope(fetch: dict[str, Any], where: str) -> tuple[str, dict[str, str], list[str]]:
    """The scope and the key names. A PEM block in any value is refused."""

    errors: list[str] = []
    secrets = fetch.get("secrets")
    if not isinstance(secrets, dict):
        return "", {}, [f"{where}: fetch.secrets is required"]
    scope = str(secrets.get("scope") or "").strip()
    keys = secrets.get("keys")
    if not isinstance(keys, dict):
        errors.append(f"{where}: fetch.secrets.keys is required")
        keys = {}
    if not scope:
        errors.append(f"{where}: fetch.secrets.scope is required")
    else:
        try:
            secret_expr(scope, "name")
        except ValueError as exc:
            errors.append(f"{where}: {exc}")
    named = {str(key): str(value).strip() for key, value in keys.items()}
    for key, value in named.items():
        if not value:
            errors.append(f"{where}: fetch.secrets.keys.{key} is required")
        else:
            try:
                secret_expr(scope or "scope", value)
            except ValueError as exc:
                errors.append(f"{where}: fetch.secrets.keys.{key}: {exc}")
    for label, value in _strings(fetch):
        if pem_in_spec(value):
            errors.append(f"{where}: {label} holds a key or certificate; name a secret key")
    return scope, named, errors


def require_name(fetch: dict[str, Any], field: str, where: str, errors: list[str]) -> str:
    value = str(fetch.get(field) or "").strip()
    if not value:
        errors.append(f"{where}: fetch.{field} is required")
    elif not IDENTIFIER.match(value):
        errors.append(f"{where}: fetch.{field} must be an identifier")
    return value


def unknown(fetch: dict[str, Any], allowed: set[str], where: str, errors: list[str]) -> None:
    extra = sorted(set(fetch) - allowed)
    if "cursor_column" in fetch or "cursor_columns" in fetch:
        errors.append(f"{where}: fetch.watermark_column is the field; name one column")
        extra = [name for name in extra if name not in {"cursor_column", "cursor_columns"}]
    if extra:
        errors.append(f"{where}: fetch has unknown field {', '.join(extra)}")


def require_watermark(fetch: dict[str, Any], where: str, errors: list[str]) -> str:
    """The one column a database fetch reads past. A missing one is a full scan and is refused."""

    column = fetch.get("watermark_column")
    if not isinstance(column, str) or not IDENTIFIER.match(column.strip()):
        errors.append(
            f"{where}: fetch.watermark_column is required; a database read is not a full scan"
        )
        return ""
    return column.strip()
