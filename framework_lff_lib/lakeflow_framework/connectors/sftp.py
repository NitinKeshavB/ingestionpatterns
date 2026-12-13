"""SFTP fetch. Files are copied into the raw volume; bronze still reads that volume."""

from __future__ import annotations

from typing import Any

from lakeflow_framework.connectors.file_landing import FileLanding
from lakeflow_framework.connectors.files import sftp_uri, wheel_task
from lakeflow_framework.connectors.secrets import secret_expr
from lakeflow_framework.connectors.spec import require_name, require_scope, unknown

_FIELDS = {"connector", "connection_name", "host", "port", "path", "secrets"}


class Sftp(FileLanding):
    source_kind = "sftp_files"

    def __init__(self) -> None:
        super().__init__("sftp")

    def validate(self, fetch: dict[str, Any], where: str = "") -> list[str]:
        errors: list[str] = []
        unknown(fetch, _FIELDS, where, errors)
        require_name(fetch, "connection_name", where, errors)
        host = str(fetch.get("host") or "").strip()
        if not host or any(character.isspace() for character in host):
            errors.append(f"{where}: fetch.host is required")
        port = fetch.get("port", 22)
        if isinstance(port, bool) or not isinstance(port, int) or not 1 <= port <= 65535:
            errors.append(f"{where}: fetch.port must be an integer from 1 to 65535")
        path = str(fetch.get("path") or "").strip()
        if not path.startswith("/"):
            errors.append(f"{where}: fetch.path must be an absolute path")
        _scope, keys, secret_problems = require_scope(fetch, where)
        errors.extend(secret_problems)
        if "user" not in keys:
            errors.append(f"{where}: fetch.secrets.keys.user is required")
        if "pem_private_key" not in keys and "password" not in keys:
            errors.append(f"{where}: fetch.secrets.keys.pem_private_key or password is required")
        return errors

    def resource(self, source: dict[str, Any]) -> dict[str, Any]:
        options = source["options"]
        port = int(options.get("port") or 22)
        remote = str(options["path"])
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
            sftp_uri(str(options["host"]), port, remote),
            "--root",
            remote,
        ]
        return {"task": wheel_task(parameters), "sql": _connection_sql(source)}


def _connection_sql(source: dict[str, Any]) -> str:
    """CREATE CONNECTION for this SFTP server. The values stay in the secret scope."""

    scope = source["scope"]
    keys = source["keys"]
    options = source["options"]
    user = secret_expr(scope, keys["user"])
    lines = [
        f"CREATE CONNECTION {source['connection_name']}",
        "TYPE sftp",
        "OPTIONS (",
        f"  host '{options['host']}',",
        f"  port '{int(options.get('port') or 22)}',",
        f"  user {user},",
    ]
    if "pem_private_key" in keys:
        lines.append(f"  pem_private_key {secret_expr(scope, keys['pem_private_key'])},")
    if "pem_key_passphrase" in keys:
        lines.append(f"  pem_key_passphrase {secret_expr(scope, keys['pem_key_passphrase'])},")
    if "password" in keys:
        lines.append(f"  password {secret_expr(scope, keys['password'])},")
    lines[-1] = lines[-1].rstrip(",")
    lines.append(");")
    lines.append("")
    return "\n".join(lines)
