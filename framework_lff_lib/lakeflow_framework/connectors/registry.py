"""Registered connectors. Empty until a concrete connector is built and fetch is accepted."""

from __future__ import annotations

from lakeflow_framework.connectors.base import Connector

CONNECTORS: dict[str, Connector] = {}


def get_connector(name: str) -> Connector:
    try:
        return CONNECTORS[name]
    except KeyError:
        raise KeyError(name) from None
