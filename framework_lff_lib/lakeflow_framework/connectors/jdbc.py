"""JDBC fetch for a database Lakeflow Connect does not cover.

DB2 uses the driver in ``drivers.JDBC_DRIVERS``. Any other engine names ``driver_class`` and
``jar`` on the spec. The jar file is installed at
``/Volumes/<catalog>/framework_meta/drivers/<jar>`` and is not committed. The password is
``secret('<scope>', '<key>')``. ``watermark_column`` is the one column read past, as ``max`` of
that column on the bronze table. No second metadata table is created.
"""

from __future__ import annotations

import argparse
import json
import re
from typing import Any

from lakeflow_framework.connectors.database_ingest import DatabaseIngest
from lakeflow_framework.connectors.drivers import CONNECT_ENGINES, JDBC_DRIVERS
from lakeflow_framework.connectors.secrets import secret_expr
from lakeflow_framework.connectors.spec import require_scope, require_watermark, unknown
from lakeflow_framework.support.sqlnames import IDENTIFIER

_FIELDS = {
    "connector",
    "engine",
    "host",
    "port",
    "database",
    "user",
    "url",
    "driver_class",
    "jar",
    "watermark_column",
    "secrets",
}
_URLS = {"db2": "jdbc:db2://{host}:{port}/{database}"}
_USER = re.compile(r"[A-Za-z0-9_@.\-]+")
_HOST = re.compile(r"[A-Za-z0-9][A-Za-z0-9.\-]*")
_CLASS = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)+")
_JAR = re.compile(r"[A-Za-z0-9][A-Za-z0-9._\-]*\.jar")
_TABLE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*")


class Jdbc(DatabaseIngest):
    source_kind = "database"

    def __init__(self, engine: str | None = None) -> None:
        super().__init__(engine or "jdbc", secret_keys=("password",))
        self.engine = engine

    def validate(self, fetch: dict[str, Any], where: str = "") -> list[str]:
        errors: list[str] = []
        unknown(fetch, _FIELDS, where, errors)
        engine = _engine(fetch, self.engine, where, errors)
        if engine in CONNECT_ENGINES:
            errors.append(
                f"{where}: fetch.engine {engine} is covered by Lakeflow Connect; "
                f"set connector to {engine}"
            )
        require_watermark(fetch, where, errors)
        _endpoint(fetch, engine, where, errors)
        _driver(fetch, engine, where, errors)
        _scope, keys, problems = require_scope(fetch, where)
        errors.extend(problems)
        if _scope and "password" not in keys:
            errors.append(f"{where}: fetch.secrets.keys.password is required")
        return errors

    def resource(self, source: dict[str, Any]) -> dict[str, Any]:
        options = source["options"]
        engine = self.engine or str(options["engine"])
        driver_class, jar_name = _resolved_driver(options, engine)
        url = _resolved_url(options, engine)
        watermark = str(options["watermark_column"])
        tables = [
            {
                "source": table["source_table"],
                "schema": table["destination_schema"],
                "table": table["destination_table"],
                "mode": table.get("mode") or "snapshot",
                "primary_keys": list(table["primary_keys"]),
            }
            for table in source["tables"]
        ]
        parameters = [
            "--catalog",
            "${var.catalog}",
            "--engine",
            engine,
            "--driver",
            driver_class,
            "--url",
            url,
            "--user",
            str(options["user"]),
            "--scope",
            source["scope"],
            "--password-key",
            source["keys"]["password"],
        ]
        parameters.extend(
            ["--watermark", watermark, "--tables", json.dumps(tables, separators=(",", ":"))]
        )
        password = secret_expr(source["scope"], source["keys"]["password"])
        jar = f"/Volumes/${{var.catalog}}/framework_meta/drivers/{jar_name}"
        sql = (
            f"-- Password for {engine}: {password}\n"
            f"-- Driver {driver_class}, jar {jar}\n"
            "-- The value stays in the secret scope. The jar is not in this repo.\n"
        )
        return {
            "owns_bronze": True,
            "dependencies": [jar],
            "sql": sql,
            "task": {
                "task_key": "fetch_jdbc",
                "environment_key": "framework_env",
                "python_wheel_task": {
                    "package_name": "lakeflow_framework",
                    "entry_point": "lakeflow-fetch-jdbc",
                    "parameters": parameters,
                },
            },
        }


def source_catalog(fetch: dict[str, Any]) -> str:
    """The name used as the source catalog when a JDBC fetch has no foreign catalog."""

    connector = str(fetch.get("connector") or "")
    engine = str(fetch.get("engine") or "")
    if connector == "jdbc":
        return engine
    if connector in JDBC_DRIVERS:
        return engine or connector
    return ""


def source_query(table: str, cursor: str, watermark: Any, *, full: bool) -> str:
    """The SELECT pushed to the database. ``full`` is a snapshot, or the first load."""

    schema, name = _checked_table(table)
    base = f"SELECT * FROM {schema}.{name}"
    if full or watermark is None:
        return base
    column = _checked_name(cursor)
    return f"{base} WHERE {column} > {sql_literal(watermark)}"


def jdbc_dbtable(query: str) -> str:
    """The ``dbtable`` option. JDBC wants a subquery, not a bare SELECT."""

    return f"({query}) AS src"


def sql_literal(value: Any) -> str:
    """A number or a quoted string. The watermark comes from bronze, not from the spec."""

    if isinstance(value, bool) or value is None:
        raise ValueError("watermark must be a number or text")
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return format(value, ".15g")
    text = value.isoformat(sep=" ") if hasattr(value, "isoformat") else str(value)
    if any(character in text for character in "\n\r"):
        raise ValueError("watermark must be one line")
    return "'" + text.replace("'", "''") + "'"


def load_tables(
    spark: Any,
    *,
    catalog: str,
    url: str,
    user: str,
    password: str,
    driver: str,
    watermark_column: str,
    tables: list[dict[str, Any]],
) -> None:
    """Read each source table and write the bronze table. The password is not logged."""

    import logging

    log = logging.getLogger("lakeflow_framework.connectors.jdbc")
    column = _checked_name(watermark_column)
    for table in tables:
        destination = f"{catalog}.{table['schema']}.{table['table']}"
        mode = str(table.get("mode") or "snapshot")
        full = mode == "snapshot" or not _table_exists(spark, destination)
        watermark = None if full else _watermark(spark, destination, column)
        if not full and watermark is None:
            full = True
        query = source_query(str(table["source"]), column, watermark, full=full)
        log.info(
            "%s %s: %s",
            table["source"],
            destination,
            "full read" if full else f"watermark {watermark}",
        )
        frame = (
            spark.read.format("jdbc")
            .option("url", url)
            .option("driver", driver)
            .option("user", user)
            .option("password", password)
            .option("dbtable", jdbc_dbtable(query))
            .load()
        )
        if mode == "merge" and _table_exists(spark, destination):
            _merge(spark, frame, destination, list(table["primary_keys"]))
        else:
            frame.write.format("delta").mode("overwrite").saveAsTable(destination)
        log.info("%s: loaded", destination)


def main(argv: list[str] | None = None) -> None:
    """Job entry point. Arguments name the secret key, never the secret value."""

    from pyspark.sql import SparkSession

    from lakeflow_framework.support.logs import job_logging, step

    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--engine", required=True)
    parser.add_argument("--driver", required=True)
    parser.add_argument("--url", required=True)
    parser.add_argument("--user", required=True)
    parser.add_argument("--scope", required=True)
    parser.add_argument("--password-key", required=True)
    parser.add_argument("--watermark", required=True)
    parser.add_argument("--tables", required=True)
    args = parser.parse_args(argv)
    log = job_logging("fetch_jdbc")
    log.info("engine %s, url %s, user %s", args.engine, args.url, args.user)
    spark = SparkSession.builder.getOrCreate()
    password = _password(spark, args.scope, args.password_key)
    tables = json.loads(args.tables)
    with step(log, "load jdbc tables into bronze"):
        load_tables(
            spark,
            catalog=args.catalog,
            url=args.url,
            user=args.user,
            password=password,
            driver=args.driver,
            watermark_column=args.watermark,
            tables=tables,
        )


def _password(spark: Any, scope: str, key: str) -> str:
    from pyspark.dbutils import DBUtils

    return str(DBUtils(spark).secrets.get(scope, key))


def _engine(fetch: dict[str, Any], locked: str | None, where: str, errors: list[str]) -> str:
    named = str(fetch.get("engine") or "").strip()
    if locked:
        if named and named != locked:
            errors.append(f"{where}: fetch.engine must be {locked}")
        return locked
    if not named:
        errors.append(f"{where}: fetch.engine is required")
    elif not IDENTIFIER.match(named):
        errors.append(f"{where}: fetch.engine must be an identifier")
    return named


def _endpoint(fetch: dict[str, Any], engine: str, where: str, errors: list[str]) -> None:
    user = str(fetch.get("user") or "").strip()
    if not _USER.fullmatch(user):
        errors.append(f"{where}: fetch.user is required")
    url = str(fetch.get("url") or "").strip()
    if url:
        if not url.startswith("jdbc:") or any(character in url for character in " \n\r'\"\\"):
            errors.append(f"{where}: fetch.url must be a jdbc url with no password in it")
        lowered = url.lower()
        if "password=" in lowered or "pwd=" in lowered or "secret(" in lowered or "BEGIN " in url:
            errors.append(f"{where}: fetch.url must be a jdbc url with no password in it")
        return
    if engine not in _URLS:
        errors.append(f"{where}: fetch.url is required for engine {engine}")
        return
    host = str(fetch.get("host") or "").strip()
    database = str(fetch.get("database") or "").strip()
    if not _HOST.fullmatch(host):
        errors.append(f"{where}: fetch.host is required")
    if not IDENTIFIER.match(database):
        errors.append(f"{where}: fetch.database must be an identifier")
    port = fetch.get("port", 0)
    if isinstance(port, bool) or not isinstance(port, int) or not 1 <= port <= 65535:
        errors.append(f"{where}: fetch.port must be an integer from 1 to 65535")


def _driver(fetch: dict[str, Any], engine: str, where: str, errors: list[str]) -> None:
    known = JDBC_DRIVERS.get(engine)
    named_class = str(fetch.get("driver_class") or "").strip()
    named_jar = str(fetch.get("jar") or "").strip()
    if known:
        if named_class and named_class != known.driver_class:
            errors.append(f"{where}: fetch.driver_class for {engine} is {known.driver_class}")
        if named_jar and named_jar != known.jar_name:
            errors.append(f"{where}: fetch.jar for {engine} is {known.jar_name}")
        return
    if not _CLASS.fullmatch(named_class):
        errors.append(f"{where}: fetch.driver_class is required")
    if not _JAR.fullmatch(named_jar) or ".." in named_jar:
        errors.append(f"{where}: fetch.jar must be a jar file name")


def _resolved_driver(options: dict[str, Any], engine: str) -> tuple[str, str]:
    known = JDBC_DRIVERS.get(engine)
    if known:
        return known.driver_class, known.jar_name
    return str(options["driver_class"]), str(options["jar"])


def _resolved_url(options: dict[str, Any], engine: str) -> str:
    url = str(options.get("url") or "").strip()
    if url:
        return url
    return _URLS[engine].format(
        host=options["host"], port=options["port"], database=options["database"]
    )


def _checked_table(table: str) -> tuple[str, str]:
    if not _TABLE.fullmatch(table):
        raise ValueError(f"source table must be schema.table, not {table}")
    schema, name = table.split(".", 1)
    return schema, name


def _checked_name(name: str) -> str:
    if not IDENTIFIER.match(name):
        raise ValueError(f"column must be an identifier, not {name}")
    return name


def _table_exists(spark: Any, name: str) -> bool:
    return bool(spark.catalog.tableExists(name))


def _watermark(spark: Any, destination: str, column: str) -> Any:
    column = _checked_name(column)
    row = spark.sql(f"SELECT max({column}) AS watermark FROM {destination}").first()
    if row is None:
        return None
    return row["watermark"]


def _merge(spark: Any, frame: Any, destination: str, keys: list[str]) -> None:
    frame.createOrReplaceTempView("_jdbc_batch")
    match = " AND ".join(f"t.{_checked_name(key)} = s.{_checked_name(key)}" for key in keys)
    spark.sql(
        f"MERGE INTO {destination} t USING _jdbc_batch s ON {match} "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )
