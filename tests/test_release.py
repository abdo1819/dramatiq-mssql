"""Failure, lifecycle and public API integration contracts."""

import json
import os
from pathlib import Path
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest
from dramatiq import Message
from dramatiq.errors import QueueJoinTimeout
from dramatiq.results.errors import ResultFailure, ResultMissing
from sqlalchemy import text

from dramatiq_mssql import MSSQLBackend
from dramatiq_mssql.cli import main
from test_broker import msg


def test_batch_and_priority(broker):
    for priority in (0, 10, -10, 20):
        broker.enqueue(msg(broker_priority=priority))
    c = broker.consume("test", prefetch=4)
    received = [next(c) for _ in range(4)]
    assert [m.options["broker_priority"] for m in received] == [20, 10, 0, -10]
    assert len(set(m.mssql_lease_token for m in received)) == 4
    assert len(broker.renew_many([m.mssql_lease_token for m in received])) == 4
    for m in received:
        c.ack(m)
    c.close()


def test_native_delay_does_not_occupy_prefetch(broker):
    broker.enqueue(msg(), delay=300)
    c = broker.consume("test.DQ")
    assert next(c) is None
    assert not c.outstanding
    time.sleep(0.35)
    received = next(c)
    assert received.options["eta"] == 0
    c.ack(received)
    c.close()


def test_bad_payload_does_not_kill_consumer(broker):
    with broker.transaction() as connection:
        connection.execute(
            text(f"INSERT INTO {broker.table}(delivery_id,queue_name,payload) VALUES(:id,'test',:data)"),
            dict(id=str(uuid4()), data=b"not json"),
        )
    broker.enqueue(msg())
    c = broker.consume("test", prefetch=2)
    received = next(c)
    assert received.actor_name == "task"
    c.ack(received)
    c.close()
    assert broker.stats()[0]["state"] == "dead"


def test_close_releases_cached_not_yielded(broker):
    for _ in range(3):
        broker.enqueue(msg())
    c = broker.consume("test", prefetch=3)
    received = next(c)
    c.close()
    assert len(broker.claim_many("test", 3)) == 2
    # The actor already handed to the worker remains owned until expiry.
    assert broker.settle(received.mssql_delivery_id, received.mssql_lease_token, "ack") == 1


def test_schema_concurrent_provisioning(broker):
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(lambda _: broker.create_schema(), range(4)))
    broker.enqueue(msg())
    assert broker.stats()[0]["messages"] == 1


def test_join_timeout_and_flush(broker):
    broker.enqueue(msg(), delay=10000)
    with pytest.raises(QueueJoinTimeout):
        broker.join("test", timeout=30)
    broker.flush("test")
    broker.join("test", timeout=30)


def test_payload_and_parameter_limits(broker):
    broker.max_payload_bytes = 1
    with pytest.raises(ValueError):
        broker.enqueue(msg())
    for delay in (-1, True, float("nan"), 2**31):
        with pytest.raises(ValueError):
            broker.enqueue(msg(), delay=delay)
    with pytest.raises(ValueError):
        broker.enqueue(msg(broker_priority="bad"))


def test_results_roundtrip_and_failure(broker):
    backend = MSSQLBackend(broker=broker, table="results_" + uuid4().hex)
    backend.create_schema()
    m = msg()
    try:
        with pytest.raises(ResultMissing):
            backend.get_result(m)
        backend.store_result(m, {"ok": 1}, ttl=10000)
        assert backend.get_result(m) == {"ok": 1}
        backend.store_exception(m, ValueError("expected"), ttl=10000)
        with pytest.raises(ResultFailure):
            backend.get_result(m)
        backend.store_result(m, "expired", ttl=0)
        with pytest.raises(ResultMissing):
            backend.get_result(m)
        assert backend.purge() == 1
    finally:
        with broker.transaction() as connection:
            connection.execute(text(f"DROP TABLE {backend.table}"))


def test_results_concurrent_upsert(broker):
    backend = MSSQLBackend(broker=broker, table="results_" + uuid4().hex)
    backend.create_schema()
    m = msg()
    try:
        with ThreadPoolExecutor(max_workers=6) as pool:
            list(pool.map(lambda n: backend.store_result(m, n, 10000), range(20)))
        assert backend.get_result(m) in range(20)
    finally:
        with broker.transaction() as c:
            c.execute(text(f"DROP TABLE {backend.table}"))


def test_autocommit_connection_rejected(broker):
    with broker.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as c:
        with c.begin():
            with pytest.raises(ValueError):
                broker.enqueue(msg(), connection=c)


def test_process_death_recovers_leases(broker):
    broker.enqueue(msg())
    script = """
import json, os, time
from dramatiq_mssql import MSSQLBroker
b=MSSQLBroker(url=os.environ['MSSQL_TEST_URL'],table=os.environ['TEST_QUEUE_TABLE'],lease_seconds=3,heartbeat_seconds=.5)
c=b.consume('test')
m=next(c)
print(json.dumps([m.mssql_delivery_id,m.mssql_lease_token]),flush=True)
time.sleep(60)
"""
    env = dict(os.environ, TEST_QUEUE_TABLE=broker.table_name, PYTHONPATH=str(Path(__file__).resolve().parents[1]))
    child = subprocess.Popen([sys.executable, "-c", script], env=env, stdout=subprocess.PIPE, text=True)
    try:
        # A timeout prevents a blocked child from hanging CI indefinitely.
        from queue import Queue
        import threading

        lines = Queue()
        threading.Thread(target=lambda: lines.put(child.stdout.readline()), daemon=True).start()
        delivery, old_token = json.loads(lines.get(timeout=15))
        child.kill()
        child.wait(timeout=5)
        deadline = time.monotonic() + 10
        row = None
        while row is None and time.monotonic() < deadline:
            row = broker.claim("test", str(uuid4()))
            if row is None:
                time.sleep(0.1)
        assert row is not None and str(row.delivery_id) == delivery
        assert str(row.lease_token) != old_token
        assert broker.settle(delivery, old_token, "ack") == 0
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=5)
        child.stdout.close()


def test_cli_stats_and_check(broker, monkeypatch, capsys):
    monkeypatch.setenv("MSSQL_BROKER_URL", os.environ["MSSQL_TEST_URL"])
    broker.enqueue(msg())
    assert main(["stats", "--table", broker.table_name]) == 0
    assert json.loads(capsys.readouterr().out)[0]["messages"] == 1
    with broker.transaction() as c:
        c.execute(text(f"UPDATE {broker.table} SET available_at=DATEADD(second,-600,SYSUTCDATETIME())"))
    assert main(["check", "--table", broker.table_name]) == 1


def test_cli_missing_credentials(monkeypatch):
    monkeypatch.delenv("MSSQL_BROKER_URL", raising=False)
    with pytest.raises(SystemExit):
        main(["stats"])


def test_batch_lease_loss_drops_cached_claims(broker):
    for _ in range(2):
        broker.enqueue(msg())
    c = broker.consume("test", prefetch=2)
    first = next(c)
    with broker.transaction() as connection:
        connection.execute(
            text(f"UPDATE {broker.table} SET lease_token=NEWID(),lease_until=DATEADD(second,60,SYSUTCDATETIME())")
        )
    deadline = time.monotonic() + 3
    while c.outstanding and time.monotonic() < deadline:
        time.sleep(0.05)
    assert not c.outstanding
    assert next(c) is None
    c.ack(first)  # stale completion cannot delete the newer claim
    c.close()
    assert broker.stats()[0]["messages"] == 2


def test_fork_discards_inherited_pool(broker):
    if not hasattr(os, "fork"):
        pytest.skip("POSIX fork required")
    import multiprocessing

    def child_send():
        broker.enqueue(msg())
        broker.close()

    # Pool already has a live connection from schema provisioning.
    child = multiprocessing.get_context("fork").Process(target=child_send)
    child.start()
    child.join(timeout=15)
    if child.is_alive():
        child.kill()
        child.join()
        pytest.fail("Forked producer did not finish")
    assert child.exitcode == 0
    broker.enqueue(msg())  # parent connection remains usable
    assert broker.stats()[0]["messages"] == 2


def test_idle_connection_killed_recovers(broker):
    from sqlalchemy import create_engine
    from sqlalchemy.pool import NullPool
    from sqlalchemy.engine import make_url

    with broker.transaction() as c:
        spid = c.execute(text("SELECT @@SPID")).scalar_one()
    admin_url = make_url(os.environ["MSSQL_TEST_URL"]).update_query_dict({"APP": "dramatiq-kill-test-" + uuid4().hex})
    killer = create_engine(admin_url, poolclass=NullPool, isolation_level="AUTOCOMMIT")
    try:
        with killer.connect() as c:
            assert c.execute(text("SELECT @@SPID")).scalar_one() != spid
            c.exec_driver_sql(f"KILL {int(spid)}")
    finally:
        killer.dispose()
    broker.enqueue(msg())
    assert broker.stats()[0]["messages"] == 1


def test_actual_worker_result_backend(broker):
    import dramatiq
    from dramatiq import Worker
    from dramatiq.results import Results

    backend = MSSQLBackend(broker=broker, table="results_" + uuid4().hex)
    backend.create_schema()
    broker.add_middleware(Results(backend=backend))

    @dramatiq.actor(broker=broker, queue_name="test", store_results=True)
    def add(a, b):
        return a + b

    worker = Worker(broker, worker_threads=2, worker_timeout=20)
    worker.start()
    try:
        message = add.send(2, 3)
        assert message.get_result(backend=backend, block=True, timeout=5000) == 5
        broker.join("test", timeout=5000)
    finally:
        worker.stop(timeout=5000)
        with broker.transaction() as c:
            c.execute(text(f"DROP TABLE {backend.table}"))


def test_old_schema_upgrade(broker):
    from dramatiq_mssql import MSSQLBroker

    legacy = MSSQLBroker(engine=broker.engine, table="legacy_" + uuid4().hex)
    try:
        with broker.transaction() as c:
            c.execute(
                text(f"""CREATE TABLE {legacy.table} (
position bigint IDENTITY PRIMARY KEY,delivery_id uniqueidentifier NOT NULL UNIQUE,
queue_name nvarchar(128) NOT NULL,payload varbinary(max) NOT NULL,
state varchar(8) NOT NULL DEFAULT 'ready',lease_token uniqueidentifier NULL,
lease_until datetime2 NULL,created_at datetime2 NOT NULL DEFAULT SYSUTCDATETIME(),dead_at datetime2 NULL)""")
            )
        legacy.create_schema()
        legacy.enqueue(msg(), delay=0)
        assert legacy.claim("test.DQ", str(uuid4())) is not None
    finally:
        with broker.transaction() as c:
            c.execute(text(f"DROP TABLE {legacy.table}"))


def test_queue_names_case_sensitive(broker):
    broker.enqueue(Message("TEST", "task", (), {}, {}))
    assert broker.claim("test", str(uuid4())) is None
    assert broker.claim("TEST", str(uuid4())) is not None


def test_failed_claim_connection_is_reported(broker):
    from dramatiq.errors import ConnectionClosed
    from sqlalchemy import event
    from sqlalchemy.exc import OperationalError

    def fail(conn, cursor, statement, params, context, many):
        raise OperationalError("injected disconnect", {}, Exception("network unavailable"))

    event.listen(broker.engine, "before_cursor_execute", fail)
    try:
        with pytest.raises(ConnectionClosed):
            broker.claim("test", str(uuid4()))
    finally:
        event.remove(broker.engine, "before_cursor_execute", fail)
    broker.enqueue(msg())
    assert broker.claim("test", str(uuid4())) is not None
