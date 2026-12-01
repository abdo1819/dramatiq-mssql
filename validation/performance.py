"""Measure stock Dramatiq transports under explicit single-node durability.

Usage: python validation/performance.py --output validation/results/performance.json
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
from importlib.metadata import version
import json
import platform
import os
import threading
import time
from uuid import uuid4

import dramatiq
from dramatiq import Worker
from dramatiq.brokers.redis import RedisBroker
from dramatiq.brokers.rabbitmq import RabbitmqBroker
from sqlalchemy import create_engine, event, text

from dramatiq_mssql import MSSQLBroker
from common import PASSWORD, delta, docker_get, percentile, prepare, resource, sql_url


def broker_for(kind, queue):
    if kind == "sql":
        b = MSSQLBroker(url=sql_url(), table=queue, query_timeout=3)
        b.create_schema()
        return b
    if kind == "redis":
        return RedisBroker(url="redis://127.0.0.1:26379", namespace=queue)
    return RabbitmqBroker(
        host="127.0.0.1",
        port=25672,
        credentials=__import__("pika").PlainCredentials("validation", PASSWORD),
        confirm_delivery=True,
    )


def run(kind, *, jobs, threads, payload_size, idle_seconds=0, sustained_seconds=0, rate=0):
    queue = "perf_" + uuid4().hex
    broker = broker_for(kind, queue)
    latencies = []
    last_completion = [0.0]
    received = set()
    lock = threading.Lock()
    done = threading.Event()
    probe_stop = threading.Event()
    probe_latencies = []
    sql_statements = [0]
    probe_engine = create_engine(sql_url(), pool_pre_ping=True)
    # A reproducible indexed business-read probe, on the same SQL database as jobs.
    with probe_engine.begin() as c:
        c.execute(
            text(
                "IF OBJECT_ID('dbo.validation_probe') IS NULL CREATE TABLE dbo.validation_probe(id int PRIMARY KEY,value int NOT NULL)"
            )
        )
        c.execute(
            text(
                "IF NOT EXISTS(SELECT 1 FROM dbo.validation_probe WHERE id=1) INSERT dbo.validation_probe VALUES(1,42)"
            )
        )
    if kind == "sql":

        def count(*args):
            sql_statements[0] += 1

        event.listen(broker.engine, "before_cursor_execute", count)

    @dramatiq.actor(broker=broker, queue_name=queue, max_retries=0)
    def work(identifier, sent, payload):
        with lock:
            latencies.append((time.perf_counter() - sent) * 1000)
            received.add(identifier)
            last_completion[0] = time.perf_counter()
            if len(received) == jobs:
                done.set()

    def probe():
        # Same 10 reads/sec in all runs. This is a round-trip probe, not a
        # representative application workload or a full OLTP benchmark.
        while not probe_stop.is_set():
            start = time.perf_counter()
            with probe_engine.connect() as c:
                assert c.execute(text("SELECT value FROM dbo.validation_probe WHERE id=1")).scalar_one() == 42
            probe_latencies.append((time.perf_counter() - start) * 1000)
            probe_stop.wait(0.1)

    def log_bytes():
        with probe_engine.connect() as c:
            return c.execute(
                text(
                    "SELECT SUM(v.num_of_bytes_written) FROM sys.dm_io_virtual_file_stats(DB_ID(),NULL) v JOIN sys.database_files f ON v.file_id=f.file_id WHERE f.type=1"
                )
            ).scalar_one()

    worker = Worker(broker, worker_threads=threads, worker_timeout=1000)
    worker.start()
    # Warm worker startup, queue declarations and pools outside measurements.
    work.send(-1, time.perf_counter(), "")
    deadline = time.monotonic() + 15
    while -1 not in received and time.monotonic() < deadline:
        time.sleep(0.01)
    broker.join(queue, timeout=15000)
    latencies.clear()
    received.clear()
    done.clear()
    before = resource(kind)
    sql_before = resource("sql")
    sql_statements[0] = 0
    log_before = log_bytes()
    start = time.perf_counter()
    probe_thread = threading.Thread(target=probe)
    probe_thread.start()
    try:
        if idle_seconds:
            time.sleep(idle_seconds)
            enqueue_duration = 0
        elif sustained_seconds:
            for identifier in range(jobs):
                target = start + identifier / rate
                delay = target - time.perf_counter()
                if delay > 0:
                    time.sleep(delay)
                work.send(identifier, time.perf_counter(), "x" * payload_size)
            enqueue_duration = time.perf_counter() - start
            if not done.wait(120):
                raise RuntimeError("Sustained run did not drain")
            broker.join(queue, timeout=120000)
        else:

            def send(identifier):
                work.send(identifier, time.perf_counter(), "x" * payload_size)

            with ThreadPoolExecutor(max_workers=4) as producers:
                list(producers.map(send, range(jobs)))
            enqueue_duration = time.perf_counter() - start
            if not done.wait(120):
                raise RuntimeError("Burst run did not drain")
            broker.join(queue, timeout=120000)
        drained_seconds = time.perf_counter() - start
        elapsed = drained_seconds if idle_seconds else max(enqueue_duration, last_completion[0] - start)
        log_after = log_bytes()
        after = resource(kind)
        sql_after = resource("sql")
        return dict(
            broker=kind,
            mode="idle" if idle_seconds else "sustained" if sustained_seconds else "burst",
            jobs=jobs,
            threads=threads,
            producer_threads=1 if sustained_seconds else 4,
            payload_bytes=payload_size,
            seconds=round(elapsed, 3),
            queue_drained_seconds=round(drained_seconds, 3),
            target_rate_per_second=rate if sustained_seconds else None,
            executions=len(latencies),
            unique_jobs=len(received),
            enqueue_per_second=round(jobs / enqueue_duration, 2) if enqueue_duration else None,
            completions_per_second=round(jobs / elapsed, 2) if not idle_seconds else 0,
            latency_ms={str(p): percentile(latencies, p) for p in (0.5, 0.95, 0.99)},
            sql_probe_ms={str(p): percentile(probe_latencies, p) for p in (0.5, 0.95, 0.99)},
            sql_probe_samples=len(probe_latencies),
            sql_broker_statements=sql_statements[0],
            sql_log_bytes_written=log_after - log_before,
            broker_resources=delta(before, after, drained_seconds),
            sql_resources=delta(sql_before, sql_after, drained_seconds),
        )
    finally:
        probe_stop.set()
        probe_thread.join(timeout=10)
        worker.stop(timeout=10000)
        if kind == "sql":
            with broker.transaction() as c:
                c.execute(text(f"DROP TABLE {broker.table}"))
        else:
            broker.flush(queue)
        broker.close()
        probe_engine.dispose()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--output", required=True)
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--jobs", type=int, default=1000)
    p.add_argument("--sustained-seconds", type=int, default=30)
    args = p.parse_args()
    prepare()
    report = dict(
        python=platform.python_version(),
        platform=platform.platform(),
        logical_cpus=os.cpu_count(),
        durability={
            "sql": "FULL recovery; DELAYED_DURABILITY=DISABLED",
            "redis": "AOF yes; appendfsync always; noeviction",
            "rabbitmq": "durable classic queues; persistent messages; publisher confirms",
        },
        dramatiq=version("dramatiq"),
        runs=[],
        images={},
    )
    for name in ("sql", "redis", "rabbitmq"):
        info = docker_get(f"containers/dramatiq-validation-{name}/json")
        report["images"][name] = dict(
            image=info["Config"]["Image"],
            image_id=info["Image"],
            repo_digests=docker_get("images/" + info["Image"] + "/json").get("RepoDigests", []),
            cpu_limit=info["HostConfig"]["NanoCpus"],
            memory_limit=info["HostConfig"]["Memory"],
        )

    def save():
        with open(args.output, "w") as file:
            json.dump(report, file, indent=2)

    for kind in ("sql", "redis", "rabbitmq"):
        r = run(kind, jobs=0, threads=4, payload_size=256, idle_seconds=15)
        report["runs"].append(r)
        save()
        print(json.dumps(r), flush=True)
    # Rotate broker order between repetitions to reduce ordering bias.
    kinds = ["sql", "redis", "rabbitmq"]
    for repeat in range(args.repeats):
        for payload in (256, 4096):
            for threads in (4, 16):
                for kind in kinds[repeat % 3 :] + kinds[: repeat % 3]:
                    r = run(kind, jobs=args.jobs, threads=threads, payload_size=payload)
                    r["repeat"] = repeat
                    report["runs"].append(r)
                    save()
                    print(json.dumps(r), flush=True)
    for kind in kinds:
        r = run(
            kind,
            jobs=100 * args.sustained_seconds,
            threads=4,
            payload_size=256,
            sustained_seconds=args.sustained_seconds,
            rate=100,
        )
        report["runs"].append(r)
        save()
        print(json.dumps(r), flush=True)


if __name__ == "__main__":
    main()
