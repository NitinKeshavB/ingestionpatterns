"""A file connector lands files in the raw volume. The bronze pipeline then reads them."""

from __future__ import annotations

from typing import Any

from lakeflow_framework.connectors.base import Connector


class FileLanding(Connector):
    def __init__(
        self,
        key: str,
        settings: tuple[str, ...] = (),
        secret_keys: tuple[str, ...] = (),
    ) -> None:
        super().__init__(key, "file", settings, secret_keys)

    def resource(self, source: dict[str, Any]) -> dict[str, Any]:
        raise NotImplementedError(f"{self.key} is not registered")
