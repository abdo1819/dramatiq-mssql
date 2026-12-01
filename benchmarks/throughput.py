"""Reproducible end-to-end Dramatiq benchmark; never a universal ranking.

All URLs are read from environment. Run only against disposable broker instances.
"""

import argparse
import json
import math
import os
import platform
import threading
import time
from importlib.metadata import version
from uuid import uuid4

import dramatiq
from dramatiq import Worker
from sqlalchemy import text

from dramatiq_mssql import MSSQLBroker


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--broker", choices=("mssql", "redis", "rabbitmq"), default="mssql")
    parser.add_argument("--messages", type=int, default=1000)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--payload-bytes", type=int, default=256)
    parser.add_argument("--timeout", type=int, default=120)
    args = parser.parse_args()
    if min(args.messages, args.threads, args.timeout) < 1 or args.payload_bytes < 0:
        parser.error("Invalid benchmark sizes")
    queue = "bench_" + uuid4().hex
    if args.broker == "mssql":
        broker = MSSQLBroker(url=os.environ["MSSQL_BROKER_URL"], table=queue)
        broker.create_schema()
    elif args.broker == "redis":
        from dramatiq.brokers.redis import RedisBroker

        broker = RedisBroker(url=os.environ["REDIS_BROKER_URL"], namespace=queue)
    else:
        from dramatiq.brokers.rabbitmq import RabbitmqBroker

        broker = RabbitmqBroker(url=os.environ["RABBITMQ_BROKER_URL"], confirm_delivery=True)
    latencies = []
    lock = threading.Lock()
    done = threading.Event()

    @dramatiq.actor(broker=broker, queue_name=queue, max_retries=0)
    def task(sent, payload):
        latency = (time.perf_counter() - sent) * 1000
        with lock:
            latencies.append(latency)
            if len(latencies) == args.messages:
                done.set()

    worker = Worker(broker, worker_threads=args.threads, worker_timeout=20)
    worker.start()
    try:
        start = time.perf_counter()
        for _ in range(args.messages):
            task.send(time.perf_counter(), "x" * args.payload_bytes)
        enqueue_duration = time.perf_counter() - start
        if not done.wait(args.timeout):
            raise RuntimeError("Benchmark did not complete")
        elapsed = time.perf_counter() - start
        broker.join(queue, timeout=args.timeout * 1000)
        samples = sorted(latencies)

        def percentile(p):
            return samples[max(0, math.ceil(len(samples) * p) - 1)]

        print(
            json.dumps(
                dict(
                    broker=args.broker,
                    python=platform.python_version(),
                    dramatiq=version("dramatiq"),
                    messages=len(samples),
                    threads=args.threads,
                    payload_bytes=args.payload_bytes,
                    enqueue_per_second=round(args.messages / enqueue_duration, 2),
                    completed_per_second=round(args.messages / elapsed, 2),
                    latency_ms={str(p): round(percentile(p), 3) for p in (0.5, 0.95, 0.99)},
                )
            )
        )
    finally:
        worker.stop(timeout=10000)
        if args.broker == "mssql":
            with broker.transaction() as c:
                c.execute(text(f"DROP TABLE {broker.table}"))
        else:
            broker.flush(queue)
        broker.close()


if __name__ == "__main__":
    main()
