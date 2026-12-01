"""Wait for disposable SQL Server and provision a test database. CI use only."""

import os
import time

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

url = URL.create(
    "mssql+pyodbc",
    username="sa",
    password=os.environ["MSSQL_SA_PASSWORD"],
    host=os.environ.get("MSSQL_HOST", "127.0.0.1"),
    port=int(os.environ.get("MSSQL_PORT", "1433")),
    database="master",
    query={"driver": "ODBC Driver 18 for SQL Server", "TrustServerCertificate": "yes"},
)
engine = create_engine(url, isolation_level="AUTOCOMMIT", connect_args={"timeout": 2})
for attempt in range(60):
    try:
        with engine.connect() as c:
            c.execute(text("SELECT 1"))
        break
    except Exception:
        if attempt == 59:
            raise RuntimeError("SQL Server did not become ready") from None
        time.sleep(2)
with engine.connect() as c:
    if not c.execute(text("SELECT DB_ID('dramatiq_test')")).scalar():
        c.exec_driver_sql("CREATE DATABASE dramatiq_test")
    rcsi = os.environ.get("TEST_RCSI", "ON")
    if rcsi not in ("ON", "OFF"):
        raise ValueError("TEST_RCSI must be ON or OFF")
    c.exec_driver_sql("ALTER DATABASE dramatiq_test SET READ_COMMITTED_SNAPSHOT " + rcsi)
engine.dispose()
# Connection URL contains credentials: write only to GitHub's environment file.
with open(os.environ["GITHUB_ENV"], "a") as file:
    file.write("MSSQL_TEST_URL=" + url.set(database="dramatiq_test").render_as_string(hide_password=False) + "\n")
