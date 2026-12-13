"""A database fetch. JDBC reads are watermark CDC: ``cursor_columns``, never a full scan."""

from __future__ import annotations

from typing import Any

from lakeflow_framework.connectors.base import Connector


class DatabaseIngest(Connector):
    def __init__(
        self,
        key: str,
        settings: tuple[str, ...] = (),
        secret_keys: tuple[str, ...] = (),
    ) -> None:
        super().__init__(key, "database", settings, secret_keys)

    def validate(self, fetch: dict[str, Any], where: str = "") -> list[str]:
        errors = super().validate(fetch)
        block = fetch.get(self.key)
        if not isinstance(block, dict):
            block = {}
        cursor = block.get("cursor_columns")
        if not block.get("watermark") and not cursor:
            errors.append(f"fetch.{self.key}.watermark is required; a JDBC read is not a full scan")
        return errors

    def resource(self, source: dict[str, Any]) -> dict[str, Any]:
        raise NotImplementedError(f"{self.key} is not registered")
