"""A source with fetch generates a job from the library connector. No Spark."""

import json
from pathlib import Path

import yaml

from lakeflow_framework.connectors.files import landed_relative, sftp_uri
from lakeflow_framework.connectors.jdbc import source_query
from lakeflow_framework.connectors.registry import get_connector
from lakeflow_framework.ingestion import load_sources, registry_rows
from lakeflow_framework.source.generate import render_files

ROOT = Path(__file__).resolve().parents[1] / "framework_spec_examples" / "connections"


def test_sftp_uri_leaves_the_user_on_the_connection():
    assert sftp_uri("sftp.example.com", 22, "/inbound/invoices") == (
        "sftp://sftp.example.com:22/inbound/invoices"
    )


def test_a_copied_file_keeps_its_name():
    assert (
        landed_relative("/inbound/invoices", "sftp://sftp.example.com:22/inbound/invoices/a.csv")
        == "a.csv"
    )


def test_sftp_fetch_generates_a_copy_task_and_names_the_secret():
    systems = load_sources(ROOT)
    system = next(item for item in systems if item.name == "sftp_demo")
    files = render_files([system])
    job = yaml.safe_load(files[".build/resources/sftp_demo_daily.job.yml"])
    tasks = job["resources"]["jobs"]["sftp_demo_daily"]["tasks"]
    assert [task["task_key"] for task in tasks] == ["fetch_files", "refresh_pipeline"]
    fetch = tasks[0]["python_wheel_task"]
    assert fetch["package_name"] == "lakeflow_framework"
    assert fetch["entry_point"] == "lakeflow-fetch-files"
    assert "sftp://sftp.example.com:22/inbound/invoices" in fetch["parameters"]
    assert tasks[1]["depends_on"] == [{"task_key": "fetch_files"}]
    sql = files[".build/resources/sftp_demo_daily.connection.sql"]
    assert "secret('aal-fdh', 'billing-sftp-pem')" in sql
    assert "BEGIN " not in sql
    pipeline = files[".build/resources/sftp_demo_daily.pipeline.yml"]
    assert "libraries:" in pipeline
    assert "ingestion_definition" not in pipeline


def test_jdbc_fetch_writes_bronze_and_names_the_driver_and_secret():
    systems = load_sources(ROOT)
    system = next(item for item in systems if item.name == "jdbc_demo")
    files = render_files([system])
    job = yaml.safe_load(files[".build/resources/jdbc_demo_nightly.job.yml"])
    tasks = job["resources"]["jobs"]["jdbc_demo_nightly"]["tasks"]
    assert [task["task_key"] for task in tasks] == ["fetch_jdbc"]
    fetch = tasks[0]["python_wheel_task"]
    assert fetch["entry_point"] == "lakeflow-fetch-jdbc"
    parameters = fetch["parameters"]
    assert "jdbc:informix-sqli://informix.example.com:9088/policies" in parameters
    assert "com.informix.jdbc.IfxDriver" in parameters
    assert "informix-password" in parameters
    jar = "/Volumes/${var.catalog}/framework_meta/drivers/informix-jdbc.jar"
    assert (
        jar
        in job["resources"]["jobs"]["jdbc_demo_nightly"]["environments"][0]["spec"]["dependencies"]
    )
    sql = files[".build/resources/jdbc_demo_nightly.connection.sql"]
    assert "secret('aal-fdh', 'informix-password')" in sql
    assert "BEGIN " not in sql
    assert ".build/resources/jdbc_demo_nightly.pipeline.yml" not in files


def test_db2_uses_the_known_driver_and_a_connect_engine_stays_on_connect():
    built = get_connector("db2").resource(
        {
            "scope": "aal-fdh",
            "keys": {"password": "db2-password"},
            "options": {
                "host": "db2.example.com",
                "port": 50000,
                "database": "POLICIES",
                "user": "policies_reader",
                "watermark_column": "UPDATED_AT",
            },
            "tables": [
                {
                    "source_table": "POL.POLICY",
                    "destination_schema": "policies_bronze",
                    "destination_table": "policies",
                    "primary_keys": ["policy_id"],
                    "mode": "merge",
                }
            ],
        }
    )
    parameters = built["task"]["python_wheel_task"]["parameters"]
    assert "com.ibm.db2.jcc.DB2Driver" in parameters
    assert "jdbc:db2://db2.example.com:50000/POLICIES" in parameters
    assert parameters[parameters.index("--watermark") + 1] == "UPDATED_AT"
    assert "secret('aal-fdh', 'db2-password')" in built["sql"]
    assert built["owns_bronze"] is True
    errors = get_connector("jdbc").validate(
        {
            "connector": "jdbc",
            "engine": "sql_server",
            "url": "jdbc:sqlserver://db.example.com",
            "user": "reader",
            "watermark_column": "updated_at",
            "driver_class": "com.example.Driver",
            "jar": "driver.jar",
            "secrets": {"scope": "aal-fdh", "keys": {"password": "erp-sql-password"}},
        },
        "source.yaml",
    )
    assert any("Lakeflow Connect" in error for error in errors)


def test_connect_sends_one_watermark_column_as_cursor_columns():
    built = get_connector("sql_server").resource(
        {
            "connection_name": "erp_sqlserver",
            "scope": "aal-fdh",
            "keys": {"password": "erp-sql-password"},
            "delivery": "erp_nightly",
            "options": {"database": "erp", "watermark_column": "updated_at"},
            "tables": [
                {
                    "source_table": "dbo.customers",
                    "destination_schema": "erp_bronze",
                    "destination_table": "customers",
                    "primary_keys": ["customer_id"],
                    "mode": "merge",
                }
            ],
        }
    )
    table = built["pipeline"]["resources"]["pipelines"]["erp_nightly_pipeline"][
        "ingestion_definition"
    ]["objects"][0]["table"]
    assert table["table_configuration"]["query_based_connector_config"]["cursor_columns"] == [
        "updated_at"
    ]


def test_the_watermark_is_stored_on_the_source_and_the_bronze_table():
    rows = registry_rows(ROOT, "aal_dev_fdh")
    source = next(
        row
        for row in rows
        if row["object_kind"] == "source_system" and row["full_name"] == "jdbc_demo"
    )
    record = json.loads(source["config_json"])
    assert record["fetch"]["watermark_column"] == "updated_at"
    assert record["fetch"]["connector"] == "jdbc"
    assert record["fetch"]["secrets"] == {"password": "informix-password"}
    assert "BEGIN " not in source["config_json"]
    pipeline = next(
        row
        for row in rows
        if row["object_kind"] == "pipeline" and row["full_name"] == "jdbc_demo_policies"
    )
    config = json.loads(pipeline["config_json"])["config"]
    assert config["raw_to_bronze"]["watermark_column"] == "updated_at"
    bronze = next(
        row
        for row in rows
        if row["object_kind"] in {"table", "streaming_table", "materialized_view"}
        and row["full_name"] == "aal_dev_fdh.policies_bronze.policies"
    )
    recorded = json.loads(bronze["config_json"])
    assert recorded["watermark_column"] == "updated_at"
    assert recorded["source_table"] == "pol.policy"
    read = next(
        row
        for row in rows
        if row["object_kind"] == "flow" and row["full_name"] == "jdbc_demo_policies.source"
    )
    assert json.loads(read["config_json"])["watermark_column"] == "updated_at"
    job = next(
        row
        for row in rows
        if row["object_kind"] == "workflow" and row["full_name"] == "jdbc_demo_nightly"
    )
    assert json.loads(job["config_json"])["fetch"]["watermark_column"] == "updated_at"


def test_a_merge_reads_past_the_watermark_and_a_snapshot_reads_the_table():
    assert source_query("pol.policy", "updated_at", "2024-01-01", full=False) == (
        "SELECT * FROM pol.policy WHERE updated_at > '2024-01-01'"
    )
    assert source_query("pol.policy", "updated_at", None, full=True) == "SELECT * FROM pol.policy"
