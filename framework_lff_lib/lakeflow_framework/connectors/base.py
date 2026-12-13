"""The contract every connector implements. Nothing here is registered yet."""

from __future__ import annotations

from typing import Any


class Connector:
    """One fetch family. ``resource`` is filled in when that connector is built."""

    def __init__(
        self,
        key: str,
        family: str,
        settings: tuple[str, ...] = (),
        secret_keys: tuple[str, ...] = (),
    ) -> None:
        self.key = key
        self.family = family
        self.settings = settings
        self.secret_keys = secret_keys

    def validate(self, fetch: dict[str, Any], where: str = "") -> list[str]:
        """Settings present, each secret key named, and no PEM text in the spec."""

        errors: list[str] = []
        block = fetch.get(self.key)
        if not isinstance(block, dict):
            block = {}
        for name in self.settings:
            if block.get(name) in (None, ""):
                errors.append(f"fetch.{self.key}.{name} is required")
        named = (fetch.get("secrets") or {}).get("keys") or {}
        if not isinstance(named, dict):
            named = {}
        for name in self.secret_keys:
            if name not in named:
                errors.append(f"fetch.secrets.keys.{name} is required")
        for label, value in _strings(fetch):
            if "BEGIN " in value:
                errors.append(f"{label} holds a key or certificate; name a secret key")
        return errors

    def resource(self, source: dict[str, Any]) -> dict[str, Any]:
        raise NotImplementedError(f"{self.key} is not registered")


def _strings(value: Any, prefix: str = "fetch") -> list[tuple[str, str]]:
    found: list[tuple[str, str]] = []
    if isinstance(value, str):
        found.append((prefix, value))
    elif isinstance(value, dict):
        for key, item in value.items():
            found.extend(_strings(item, f"{prefix}.{key}"))
    elif isinstance(value, list):
        for index, item in enumerate(value):
            found.extend(_strings(item, f"{prefix}[{index}]"))
    return found
