"""Registered connectors. ``generate`` calls ``get_connector`` for a source that sets ``fetch``."""

from __future__ import annotations

from lakeflow_framework.connectors.base import Connector
from lakeflow_framework.connectors.connect import Connect
from lakeflow_framework.connectors.drivers import JDBC_DRIVERS
from lakeflow_framework.connectors.jdbc import Jdbc
from lakeflow_framework.connectors.sftp import Sftp
from lakeflow_framework.connectors.sharepoint import Sharepoint

CONNECTORS: dict[str, Connector] = {
    "sftp": Sftp(),
    "sharepoint": Sharepoint(),
    "sql_server": Connect("sql_server"),
    "azure_sql": Connect("azure_sql"),
    "postgresql": Connect("postgresql"),
    "mysql": Connect("mysql", catalog=False),
    "oracle": Connect("oracle"),
    "jdbc": Jdbc(),
    **{engine: Jdbc(engine=engine) for engine in JDBC_DRIVERS},
}


def get_connector(name: str) -> Connector:
    try:
        return CONNECTORS[name]
    except KeyError:
        raise KeyError(name) from None
