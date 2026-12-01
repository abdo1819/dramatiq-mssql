import os
from uuid import uuid4
import pytest
import pyodbc
from sqlalchemy import create_engine, text
from dramatiq_mssql import MSSQLBroker


# SQLAlchemy owns test connection lifetimes; a second ODBC pool would reuse
# server sessions deliberately killed by recovery tests. Set before first SQL.
pyodbc.pooling = False


@pytest.fixture
def broker():
    url = os.environ.get("MSSQL_TEST_URL")
    if not url:
        pytest.skip("MSSQL_TEST_URL is required for SQL Server integration tests")
    engine = create_engine(url, isolation_level="READ COMMITTED", pool_pre_ping=True)
    b = MSSQLBroker(
        engine=engine, table="test_" + uuid4().hex, lease_seconds=3, heartbeat_seconds=0.5, poll_interval=0.01
    )
    b.create_schema()
    b.declare_queue("test")
    try:
        yield b
    finally:
        b.close()
        with engine.begin() as c:
            c.execute(text(f"DROP TABLE {b.table}"))
        engine.dispose()


def pytest_addoption(parser):
    parser.addoption("--require-mssql", action="store_true", help="Fail rather than skip if SQL credentials are absent")


def pytest_configure(config):
    if config.getoption("--require-mssql") and not os.environ.get("MSSQL_TEST_URL"):
        raise pytest.UsageError("MSSQL_TEST_URL is required")


def pytest_collection_modifyitems(items):
    for item in items:
        if "broker" in item.fixturenames:
            item.add_marker(pytest.mark.integration)
