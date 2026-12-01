"""Real SQL restart/TCP interruption and long-running/concurrent job checks.

Only the isolated dramatiq-validation-sql container may be restarted.
"""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
import logging
import select
import socket
import subprocess
import threading
import time
from uuid import uuid4

import dramatiq
from dramatiq import Worker
from sqlalchemy import text

from dramatiq_mssql import MSSQLBroker
from dramatiq.errors import ConnectionClosed
from common import prepare, sql_url


class TCPProxy:
    """Cut existing and new TCP connections without touching the Docker host."""

    def __init__(self):
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen()
        self.listener.settimeout(0.2)
        self.port = self.listener.getsockname()[1]
        self.lock = threading.Lock()
        self.connections = set()
        self.available = True
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.accept, daemon=True)
        self.thread.start()

    def accept(self):
        while not self.stop.is_set():
            try:
                client, _ = self.listener.accept()
            except (socket.timeout, OSError):
                continue
            with self.lock:
                available = self.available
            if not available:
                client.close()
                continue
            try:
                server = socket.create_connection(("127.0.0.1", 21433), timeout=2)
            except OSError:
                client.close()
                continue
            with self.lock:
                self.connections.update((client, server))
            threading.Thread(target=self.relay, args=(client, server), daemon=True).start()

    def relay(self, client, server):
        try:
            while not self.stop.is_set():
                readable, _, _ = select.select([client, server], [], [], 0.2)
                for source in readable:
                    data = source.recv(65536)
                    if not data:
                        return
                    (server if source is client else client).sendall(data)
        except OSError:
            pass
        finally:
            with self.lock:
                self.connections.discard(client)
                self.connections.discard(server)
            client.close()
            server.close()

    def cut(self):
        with self.lock:
            self.available = False
            connections = list(self.connections)
        for connection in connections:
            try:
                connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            connection.close()

    def restore(self):
        with self.lock:
            self.available = True

    def close(self):
        self.stop.set()
        self.cut()
        self.listener.close()
        self.thread.join(timeout=3)


def run(scenario):
    proxy = TCPProxy() if scenario == "tcp_interruption" else None
    queue = "failure_" + uuid4().hex
    broker = MSSQLBroker(
        url=sql_url(port=proxy.port if proxy else 21433),
        table=queue,
        lease_seconds=6,
        heartbeat_seconds=1,
        query_timeout=2,
        poll_interval=0.02,
        max_poll_interval=0.2,
    )
    broker.create_schema()
    lock = threading.Lock()
    counts = Counter()
    started = threading.Event()
    execution_gate = threading.Event()
    done = threading.Event()
    expected = 12 if scenario == "long_running" else 400 if scenario == "concurrent_producers" else 100
    duration = 8 if scenario == "long_running" else 0.03

    @dramatiq.actor(broker=broker, queue_name=queue, max_retries=0)
    def work(identifier):
        started.set()
        if not execution_gate.wait(30):
            raise RuntimeError("Fault harness did not release active actors")
        time.sleep(duration)
        # Model an idempotent external effect, indexed by business job ID.
        with lock:
            counts[identifier] += 1
            if len(counts) == expected:
                done.set()

    worker = Worker(broker, worker_threads=4, worker_timeout=50)
    fault_start = None
    restored_at = None
    enqueue_error = None
    started_at = time.monotonic()
    try:
        if scenario == "concurrent_producers":
            with ThreadPoolExecutor(max_workers=8) as producers:
                list(producers.map(work.send, range(expected)))
        else:
            for identifier in range(expected):
                work.send(identifier)
        worker.start()
        if not started.wait(15):
            raise RuntimeError("Worker did not start")
        if scenario == "database_restart":
            fault_start = time.monotonic()
            assert not counts, "Jobs must be active, not already completed, at fault injection"
            restart = subprocess.Popen(
                ["docker", "restart", "--time", "1", "dramatiq-validation-sql"], stdout=subprocess.DEVNULL
            )
            time.sleep(0.3)
            execution_gate.set()
            restart.wait(timeout=60)
            assert restart.returncode == 0
            # Probe through a new connection; no blanket retry of business writes.
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline:
                try:
                    with broker.transaction() as c:
                        c.execute(text("SELECT 1"))
                    break
                except ConnectionClosed:
                    time.sleep(0.5)
            else:
                raise RuntimeError("SQL did not recover")
            restored_at = time.monotonic()
        elif scenario == "tcp_interruption":
            fault_start = time.monotonic()
            assert not counts, "Jobs must be active at fault injection"
            proxy.cut()
            execution_gate.set()
            try:
                broker.enqueue(work.message(-999))
            except ConnectionClosed:
                enqueue_error = "ConnectionClosed"
            else:
                raise AssertionError("Enqueue unexpectedly succeeded during complete TCP cutoff")
            time.sleep(8)
            proxy.restore()
            restored_at = time.monotonic()
        execution_gate.set()
        if not done.wait(150):
            raise AssertionError(f"Only {len(counts)}/{expected} jobs recovered")
        broker.join(queue, timeout=150000)
        finished = time.monotonic()
        assert set(counts) == set(range(expected))
        assert not broker.stats()
        return dict(
            scenario=scenario,
            outcome="passed",
            expected_jobs=expected,
            unique_effects=len(counts),
            executions=sum(counts.values()),
            duplicate_executions=sum(counts.values()) - expected,
            total_seconds=round(finished - started_at, 3),
            lease_seconds=6,
            heartbeat_seconds=1,
            actor_seconds=duration,
            enqueue_during_cutoff=enqueue_error,
            outage_seconds=round(restored_at - fault_start, 3) if restored_at else None,
            drain_after_restore_seconds=round(finished - restored_at, 3) if restored_at else None,
        )
    finally:
        execution_gate.set()
        try:
            worker.stop(timeout=10000)
        finally:
            if proxy:
                proxy.restore()
            try:
                with broker.transaction() as c:
                    c.execute(text(f"DROP TABLE {broker.table}"))
            finally:
                broker.close()
                if proxy:
                    proxy.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    prepare()
    logging.basicConfig(level=logging.ERROR)
    records = []
    for scenario in ("database_restart", "tcp_interruption", "long_running", "concurrent_producers"):
        try:
            result = run(scenario)
        except Exception as exc:
            result = dict(scenario=scenario, outcome="failed", error_type=type(exc).__name__)
            records.append(result)
            with open(args.output, "w") as file:
                json.dump(records, file, indent=2)
            raise
        records.append(result)
        with open(args.output, "w") as file:
            json.dump(records, file, indent=2)
        print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
