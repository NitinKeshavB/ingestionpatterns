"""The connector skeleton. Nothing is registered, and no workspace is contacted."""

import pytest

from lakeflow_framework.connectors import (
    CONNECT_ENGINES,
    CONNECTORS,
    get_connector,
    jar_volume_path,
    pem_in_spec,
    secret_expr,
)
from lakeflow_framework.connectors.database_ingest import DatabaseIngest
from lakeflow_framework.connectors.drivers import driver_for


def test_db2_uses_the_jcc_driver_on_the_shared_volume():
    driver = driver_for("db2")
    assert driver.driver_class == "com.ibm.db2.jcc.DB2Driver"
    assert jar_volume_path("aal_dev_fdh", "db2") == (
        "/Volumes/aal_dev_fdh/framework_meta/drivers/db2-jcc.jar"
    )


def test_connect_engines_do_not_take_a_jar_from_this_registry():
    assert "sql_server" in CONNECT_ENGINES
    assert "db2" not in CONNECT_ENGINES
    with pytest.raises(KeyError):
        driver_for("sql_server")


def test_secret_expr_names_the_scope_and_rejects_a_pem():
    assert secret_expr("aal-fdh", "db2-password") == "secret('aal-fdh', 'db2-password')"
    assert pem_in_spec("value has BEGIN in it")
    assert not pem_in_spec("db2-password")
    with pytest.raises(ValueError):
        secret_expr("aal fdh", "db2-password")


def test_jdbc_read_requires_a_watermark_and_unknown_connectors_are_refused():
    errors = DatabaseIngest(key="db2", secret_keys=("password",)).validate(
        {"db2": {"host": "db.example"}, "secrets": {"keys": {}}}
    )
    assert any("watermark" in error for error in errors)
    assert get_connector("sftp").key == "sftp"
    assert "sharepoint" in CONNECTORS
    with pytest.raises(KeyError):
        get_connector("missing")
