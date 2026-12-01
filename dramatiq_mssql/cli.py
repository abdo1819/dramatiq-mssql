"""Administrative commands. Credentials are read from environment only."""

import argparse
import json
import os
import sys

from .broker import MSSQLBroker
from .results import MSSQLBackend


def main(argv=None):
    parser = argparse.ArgumentParser(prog="dramatiq-mssql")
    parser.add_argument("command", choices=("init", "stats", "check", "purge"))
    parser.add_argument("--schema", default="dbo")
    parser.add_argument("--table", default="dramatiq_messages")
    parser.add_argument("--results", action="store_true")
    parser.add_argument("--retention-seconds", type=int, default=604800)
    parser.add_argument("--max-ready-age-seconds", type=int, default=300)
    args = parser.parse_args(argv)
    url = os.environ.get("MSSQL_BROKER_URL")
    if not url:
        parser.error("Set MSSQL_BROKER_URL; never pass secrets as command-line arguments")
    broker = None
    try:
        broker = MSSQLBroker(url=url, schema=args.schema, table=args.table, middleware=[])
        backend = MSSQLBackend(broker=broker) if args.results else None
        if args.command == "init":
            broker.create_schema()
            if backend:
                backend.create_schema()
            print(json.dumps({"schema": "ready"}))
        elif args.command in ("stats", "check"):
            stats = broker.stats()
            print(json.dumps(stats))
            if args.command == "check" and any(
                r["oldest_ready_ms"] > args.max_ready_age_seconds * 1000 or r["expired_leases"] for r in stats
            ):
                return 1
        else:
            result = {"dead_deleted": broker.purge_dead(retention_seconds=args.retention_seconds)}
            if backend:
                result["results_deleted"] = backend.purge()
            print(json.dumps(result))
        return 0
    except Exception as exc:
        # DBAPI diagnostics can contain parameters or credentials; retain
        # detailed diagnostics in caller-controlled debugging, not CLI output.
        print(f"{type(exc).__name__}: broker operation failed", file=sys.stderr)
        return 2
    finally:
        if broker:
            broker.close()


if __name__ == "__main__":
    raise SystemExit(main())
