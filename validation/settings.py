"""Capture settings and host facts; never store credentials or payloads."""

import datetime
import json
import os
import platform
from pathlib import Path

import redis
import requests
from sqlalchemy import create_engine, text

from common import PASSWORD, ROOT, sql_url


def main():
    engine = create_engine(sql_url())
    with engine.connect() as c:
        sql = dict(
            c.execute(
                text(
                    "SELECT CONVERT(varchar(40),SERVERPROPERTY('ProductVersion')) AS product_version, recovery_model_desc,delayed_durability_desc,is_read_committed_snapshot_on FROM sys.databases WHERE database_id=DB_ID()"
                )
            )
            .mappings()
            .one()
        )
    engine.dispose()
    r = redis.Redis(host="127.0.0.1", port=26379, decode_responses=True)
    redis_settings = r.config_get("appendonly", "appendfsync", "maxmemory-policy")
    redis_settings["version"] = r.info("server")["redis_version"]
    r.close()
    overview = requests.get("http://127.0.0.1:25673/api/overview", auth=("validation", PASSWORD), timeout=5)
    overview.raise_for_status()
    queues = requests.get("http://127.0.0.1:25673/api/queues", auth=("validation", PASSWORD), timeout=5)
    queues.raise_for_status()
    result = {
        "sql": sql,
        "redis": redis_settings,
        "rabbitmq": {
            "version": overview.json()["rabbitmq_version"],
            "queue_count_checked": len(queues.json()),
            "all_queues_durable": all(q["durable"] for q in queues.json()),
            "queue_types": sorted(set(q.get("type") for q in queues.json())),
            "publisher_confirms": True,
            "message_delivery_mode": 2,
        },
        "replication": "none; single node per transport",
    }
    (ROOT / "validation/results/durability.json").write_text(json.dumps(result, indent=2))
    cpu = "unknown"
    for line in Path("/proc/cpuinfo").read_text().splitlines():
        if line.startswith("model name"):
            cpu = line.split(":", 1)[1].strip()
            break
    host = {
        "recorded_at_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "platform": platform.platform(),
        "logical_cpus": os.cpu_count(),
        "cpu_model": cpu,
        "memory_total_kib": int(Path("/proc/meminfo").read_text().splitlines()[0].split()[1]),
        "placement": "single local Docker host; loopback published ports; existing development services remain running",
        "sql_memory_limit_gib": 3,
        "other_memory_limit_gib": 1,
        "cpu_limit_per_service": 2,
    }
    (ROOT / "validation/results/host.json").write_text(json.dumps(host, indent=2))
    print("Sanitized settings and host facts recorded")


if __name__ == "__main__":
    main()
