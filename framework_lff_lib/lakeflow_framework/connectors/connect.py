"""Lakeflow Connect query-based fetch. The source table is written straight to bronze."""

from __future__ import annotations

from typing import Any

from lakeflow_framework.connectors.database_ingest import DatabaseIngest
from lakeflow_framework.connectors.secrets import secret_expr
from lakeflow_framework.connectors.spec import (
    require_name,
    require_scope,
    require_watermark,
    unknown,
)

# Query-based ingestion keeps the current row. snapshot and merge both do that; neither is history.
_SCD = "SCD_TYPE_1"
_FIELDS = {"connector", "connection_name", "database", "watermark_column", "secrets"}


class Connect(DatabaseIngest):
    source_kind = "database"

    def __init__(self, key: str, *, catalog: bool = True) -> None:
        super().__init__(key, secret_keys=("password",))
        self.catalog = catalog

    def validate(self, fetch: dict[str, Any], where: str = "") -> list[str]:
        errors: list[str] = []
        unknown(fetch, _FIELDS, where, errors)
        require_name(fetch, "connection_name", where, errors)
        if self.catalog:
            require_name(fetch, "database", where, errors)
        elif "database" in fetch:
            errors.append(
                f"{where}: fetch.database is not used for {self.key}; name it in source.table"
            )
        require_watermark(fetch, where, errors)
        _scope, keys, problems = require_scope(fetch, where)
        errors.extend(problems)
        if "password" not in keys:
            errors.append(f"{where}: fetch.secrets.keys.password is required")
        return errors

    def resource(self, source: dict[str, Any]) -> dict[str, Any]:
        options = source["options"]
        database = str(options.get("database") or "")
        objects = []
        for table in source["tables"]:
            schema, name = str(table["source_table"]).split(".", 1)
            if self.key == "oracle":
                schema, name = schema.upper(), name.upper()
            item: dict[str, Any] = {
                "source_schema": schema,
                "source_table": name,
                "destination_catalog": "${var.catalog}",
                "destination_schema": table["destination_schema"],
                "destination_table": table["destination_table"],
                "table_configuration": {
                    "scd_type": _SCD,
                    "primary_keys": list(table["primary_keys"]),
                    "query_based_connector_config": {
                        # Lakeflow Connect names this list cursor_columns. The spec names one column.
                        "cursor_columns": [str(options["watermark_column"])]
                    },
                },
            }
            if self.catalog:
                item["source_catalog"] = database
            objects.append({"table": item})
        name = source["delivery"]
        pipeline = {
            "name": name,
            "catalog": "${var.catalog}",
            "schema": "framework_meta",
            "serverless": True,
            "channel": "current",
            "ingestion_definition": {
                "connection_name": source["connection_name"],
                "objects": objects,
            },
        }
        if source.get("run_as"):
            pipeline["run_as"] = {"service_principal_name": source["run_as"]}
        password = secret_expr(source["scope"], source["keys"]["password"])
        sql = (
            f"-- Password on connection {source['connection_name']}: {password}\n"
            "-- Create that connection in Catalog Explorer. The value stays in the secret scope.\n"
        )
        return {
            "pipeline": {"resources": {"pipelines": {f"{name}_pipeline": pipeline}}},
            "sql": sql,
        }
