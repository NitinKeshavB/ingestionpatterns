"""JDBC drivers for engines that have no Lakeflow Connect connector.

The jar is not in this repo. DB2 is the known driver. Any other engine names its class and jar
file on the spec. The file sits on the platform volume.
"""

from __future__ import annotations

from dataclasses import dataclass

# Engines Lakeflow Connect already covers. They do not take a jar from this registry.
CONNECT_ENGINES = frozenset({"sql_server", "azure_sql", "postgresql", "mysql", "oracle"})


@dataclass(frozen=True)
class JdbcDriver:
    engine: str
    driver_class: str
    jar_name: str


JDBC_DRIVERS: dict[str, JdbcDriver] = {
    "db2": JdbcDriver("db2", "com.ibm.db2.jcc.DB2Driver", "db2-jcc.jar"),
}


def driver_for(engine: str) -> JdbcDriver:
    try:
        return JDBC_DRIVERS[engine]
    except KeyError:
        raise KeyError(engine) from None


def jar_volume_path(catalog: str, engine: str) -> str:
    """``/Volumes/<catalog>/framework_meta/drivers/<jar>``. One jar for every source of that engine."""

    if not catalog or "/" in catalog:
        raise ValueError("catalog must be one name")
    driver = driver_for(engine)
    return f"/Volumes/{catalog}/framework_meta/drivers/{driver.jar_name}"
