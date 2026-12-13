"""SharePoint fetch. Each file is copied into the raw volume in the format it has on the site."""

from __future__ import annotations

from typing import Any

from lakeflow_framework.connectors.file_landing import FileLanding
from lakeflow_framework.connectors.files import wheel_task
from lakeflow_framework.connectors.secrets import secret_expr
from lakeflow_framework.connectors.spec import require_name, require_scope, unknown

_FIELDS = {"connector", "connection_name", "url", "secrets"}


class Sharepoint(FileLanding):
    source_kind = "sharepoint_files"

    def __init__(self) -> None:
        super().__init__("sharepoint")

    def validate(self, fetch: dict[str, Any], where: str = "") -> list[str]:
        errors: list[str] = []
        unknown(fetch, _FIELDS, where, errors)
        require_name(fetch, "connection_name", where, errors)
        url = str(fetch.get("url") or "").strip()
        if not url.startswith("https://"):
            errors.append(f"{where}: fetch.url must be an https SharePoint site, folder, or file")
        errors.extend(require_scope(fetch, where)[2])
        return errors

    def resource(self, source: dict[str, Any]) -> dict[str, Any]:
        url = str(source["options"]["url"])
        folder = str(source.get("folder") or "")
        parameters = [
            "--catalog",
            "${var.catalog}",
            "--schema",
            source["schema"],
            "--volume",
            source["volume"],
            "--folder",
            folder,
            "--connection",
            source["connection_name"],
            "--source",
            url,
            "--root",
            url,
        ]
        return {"task": wheel_task(parameters), "sql": _note(source)}


def _note(source: dict[str, Any]) -> str:
    """The connection is created in Catalog Explorer. A client secret is named, not stored."""

    lines = [
        f"-- Create connection {source['connection_name']} in Catalog Explorer (OAuth).",
        "-- The spec does not hold the secret value.",
    ]
    key = source["keys"].get("client_secret")
    if key:
        lines.append(f"-- client_secret {secret_expr(source['scope'], key)}")
    lines.append("")
    return "\n".join(lines)
