"""Copy a file source into the raw volume without changing the file."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any


def wheel_task(parameters: list[str]) -> dict[str, Any]:
    """A job task that runs ``lakeflow-fetch-files`` from the framework wheel."""

    return {
        "task_key": "fetch_files",
        "environment_key": "framework_env",
        "python_wheel_task": {
            "package_name": "lakeflow_framework",
            "entry_point": "lakeflow-fetch-files",
            "parameters": parameters,
        },
    }


def sftp_uri(host: str, port: int, path: str) -> str:
    """``sftp://<host>:<port>/<absolute path>``. The user stays on the connection."""

    return f"sftp://{host}:{port}{path if path.startswith('/') else '/' + path}"


def landed_relative(root: str, file_path: str) -> str:
    """The path under the volume for one source file. ``..`` is refused."""

    root = root.rstrip("/")
    path = file_path
    if "://" in path and root.startswith("/"):
        tail = path.split("://", 1)[1]
        slash = tail.find("/")
        path = tail[slash:] if slash >= 0 else tail
    if root and (path == root or path.startswith(root + "/")):
        relative = path[len(root) :].lstrip("/")
    else:
        relative = path.rstrip("/").rsplit("/", 1)[-1]
    parts = [part for part in relative.split("/") if part not in ("", ".")]
    if not parts or any(part == ".." for part in parts):
        raise ValueError(f"cannot place {file_path} under the volume")
    return "/".join(parts)


def copy_files(
    spark: Any,
    *,
    source: str,
    connection: str,
    destination: str,
    volume_root: str,
    root: str,
) -> int:
    """Stream the source as ``binaryFile`` and write each file into the volume unchanged.

    ``schemaLocation`` and ``checkpointLocation`` sit under ``<volume>/_fetch``, which Auto Loader
    skips. They are set here because this runs as a job, not inside a pipeline.
    """

    import logging

    log = logging.getLogger("lakeflow_framework.connectors.files")
    base = volume_root.rstrip("/") + "/_fetch"
    placed = 0

    def write(batch: Any, _epoch: int) -> None:
        nonlocal placed
        for row in batch.toLocalIterator():
            relative = landed_relative(root, str(row.path))
            target = Path(destination.rstrip("/")) / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(bytes(row.content))
            placed += 1
            log.info("placed %s", target)

    query = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "binaryFile")
        .option("databricks.connection", connection)
        .option("cloudFiles.schemaLocation", base + "/schema")
        .load(source)
        .writeStream.foreachBatch(write)
        .option("checkpointLocation", base + "/checkpoint")
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    log.info("placed %d file(s) from %s into %s", placed, source, destination)
    return placed


def main(argv: list[str] | None = None) -> None:
    """Job entry point. Arguments name the connection and the volume, never a secret value."""

    from pyspark.sql import SparkSession

    from lakeflow_framework.support.logs import job_logging, step

    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--volume", required=True)
    parser.add_argument("--folder", default="")
    parser.add_argument("--connection", required=True)
    parser.add_argument("--source", required=True)
    parser.add_argument("--root", required=True)
    args = parser.parse_args(argv)
    log = job_logging("fetch_files")
    volume_root = f"/Volumes/{args.catalog}/{args.schema}/{args.volume}"
    folder = args.folder.strip("/")
    destination = f"{volume_root}/{folder}" if folder else volume_root
    log.info("connection %s, source %s, destination %s", args.connection, args.source, destination)
    spark = SparkSession.builder.getOrCreate()
    with step(log, "copy files into the volume"):
        copy_files(
            spark,
            source=args.source,
            connection=args.connection,
            destination=destination,
            volume_root=volume_root,
            root=args.root,
        )
