"""Local disposable-service configuration and measurement helpers."""

import http.client
import json
import math
import os
import socket
import time
from pathlib import Path

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
import pyodbc

pyodbc.pooling = False
ROOT = Path(__file__).resolve().parents[1]
PASSWORD = os.environ.get("VALIDATION_PASSWORD", "Disposable_validation_83!")


def sql_url(port=21433, database="dramatiq_validation"):
    return URL.create(
        "mssql+pyodbc",
        username="sa",
        password=PASSWORD,
        host="127.0.0.1",
        port=port,
        database=database,
        query={"driver": "ODBC Driver 18 for SQL Server", "TrustServerCertificate": "yes"},
    )


def prepare():
    engine = create_engine(sql_url(database="master"), isolation_level="AUTOCOMMIT", connect_args={"timeout": 2})
    for _ in range(90):
        try:
            with engine.connect() as c:
                if not c.execute(text("SELECT DB_ID('dramatiq_validation')")).scalar():
                    c.exec_driver_sql("CREATE DATABASE dramatiq_validation")
                c.exec_driver_sql("ALTER DATABASE dramatiq_validation SET DELAYED_DURABILITY=DISABLED")
                c.exec_driver_sql("ALTER DATABASE dramatiq_validation SET RECOVERY FULL")
                c.exec_driver_sql("ALTER DATABASE dramatiq_validation SET READ_COMMITTED_SNAPSHOT ON")
            break
        except Exception:
            time.sleep(2)
    else:
        raise RuntimeError("Disposable SQL Server did not start")
    engine.dispose()


def percentile(values, p):
    values = sorted(values)
    return round(values[max(0, math.ceil(len(values) * p) - 1)], 3) if values else None


class DockerHTTP(http.client.HTTPConnection):
    def __init__(self):
        super().__init__("localhost", timeout=10)

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(10)
        self.sock.connect("/var/run/docker.sock")


def docker_get(endpoint):
    connection = DockerHTTP()
    try:
        connection.request("GET", "/v1.41/" + endpoint)
        response = connection.getresponse()
        if response.status != 200:
            raise RuntimeError("Docker API request failed")
        return json.loads(response.read())
    finally:
        connection.close()


def resource(name):
    stats = docker_get(f"containers/dramatiq-validation-{name}/stats?stream=false&one-shot=true")
    io = stats.get("blkio_stats", {}).get("io_service_bytes_recursive") or []
    return {
        "block_io_available": bool(io),
        "cpu_ns": stats["cpu_stats"]["cpu_usage"]["total_usage"],
        "memory_bytes": stats["memory_stats"].get("usage", 0),
        "read_bytes": sum(r["value"] for r in io if r["op"].lower() == "read"),
        "write_bytes": sum(r["value"] for r in io if r["op"].lower() == "write"),
    }


def delta(before, after, elapsed):
    return {
        "cpu_core_percent": round((after["cpu_ns"] - before["cpu_ns"]) / 1e9 / elapsed * 100, 3),
        "memory_end_mib": round(after["memory_bytes"] / 2**20, 2),
        "block_read_bytes": after["read_bytes"] - before["read_bytes"]
        if before["block_io_available"] and after["block_io_available"]
        else None,
        "block_write_bytes": after["write_bytes"] - before["write_bytes"]
        if before["block_io_available"] and after["block_io_available"]
        else None,
    }
