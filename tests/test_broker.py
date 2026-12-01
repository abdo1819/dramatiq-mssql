import threading
import time
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import dramatiq
import pytest
from dramatiq import Message, Worker
from sqlalchemy import text
from dramatiq_mssql import MSSQLBroker


def msg(**options):
    return Message("test", "task", (), {}, options)


def test_validation():
    with pytest.raises(ValueError):
        MSSQLBroker(url="mssql+pyodbc://", table="bad; DROP TABLE x")
    with pytest.raises(ValueError):
        MSSQLBroker(url="mssql+pyodbc://", heartbeat_seconds=40)


def test_roundtrip_and_nack(broker):
    original = msg()
    broker.enqueue(original)
    c = broker.consume("test")
    received = next(c)
    assert received.message_id == original.message_id
    c.nack(received)
    assert next(c) is None
    broker.join("test", timeout=100)
    assert broker.purge_dead(retention_seconds=0) == 1
    c.close()


def test_transaction_rollback_and_commit(broker):
    with pytest.raises(RuntimeError):
        with broker.engine.begin() as c:
            broker.enqueue(msg(), connection=c)
            raise RuntimeError("business transaction rolled back")
    assert broker.claim("test", str(uuid4())) is None
    with broker.engine.begin() as c:
        broker.enqueue(msg(), connection=c)
    assert broker.claim("test", str(uuid4())) is not None


def test_unique_deliveries_for_same_logical_message(broker):
    m = msg()
    broker.enqueue(m)
    broker.enqueue(m)
    a = broker.claim("test", str(uuid4()))
    b = broker.claim("test", str(uuid4()))
    assert a.delivery_id != b.delivery_id


def test_concurrent_claims(broker):
    for _ in range(40):
        broker.enqueue(msg())

    completed = 0
    lock = threading.Lock()

    def drain(_):
        nonlocal completed
        found = []
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            with lock:
                if completed == 40:
                    return found
            token = str(uuid4())
            row = broker.claim("test", token)
            if row is None:
                # READPAST can temporarily skip all candidates held by another
                # claimant. An empty read is not evidence the queue is drained.
                time.sleep(0.005)
                continue
            found.append(str(row.delivery_id))
            assert broker.settle(str(row.delivery_id), token, "ack") == 1
            with lock:
                completed += 1
        raise AssertionError("Concurrent consumers did not drain all 40 jobs")

    with ThreadPoolExecutor(max_workers=8) as pool:
        deliveries = sum(pool.map(drain, range(8)), [])
    assert len(deliveries) == len(set(deliveries)) == 40
    broker.join("test", timeout=500)


def test_expiry_and_stale_ack_fencing(broker):
    broker.enqueue(msg())
    old_token, new_token = str(uuid4()), str(uuid4())
    old = broker.claim("test", old_token)
    with broker.engine.begin() as c:
        c.execute(text(f"UPDATE {broker.table} SET lease_until=DATEADD(second,-1,SYSUTCDATETIME())"))
    assert broker.settle(str(old.delivery_id), old_token, "ack") == 0
    new = broker.claim("test", new_token)
    assert new.delivery_id == old.delivery_id
    assert broker.settle(str(old.delivery_id), old_token, "ack") == 0
    assert broker.settle(str(new.delivery_id), new_token, "ack") == 1


def test_prefetch_and_requeue(broker):
    broker.enqueue(msg())
    broker.enqueue(msg())
    c = broker.consume("test", prefetch=1)
    m = next(c)
    assert next(c) is None
    c.requeue([m])
    m2 = next(c)
    c.ack(m2)
    c.ack(next(c))
    c.close()
    broker.join("test", timeout=500)


def test_heartbeat_keeps_long_execution_owned(broker):
    broker.enqueue(msg())
    c = broker.consume("test")
    m = next(c)
    time.sleep(4)
    assert broker.claim("test", str(uuid4())) is None
    c.ack(m)
    c.close()


def test_actual_worker_retries_and_delays(broker):
    done = threading.Event()
    attempts = []

    @dramatiq.actor(broker=broker, queue_name="test", max_retries=1, min_backoff=10, max_backoff=20)
    def task():
        attempts.append(time.monotonic())
        if len(attempts) == 1:
            raise ValueError("retry me")
        done.set()

    worker = Worker(broker, worker_threads=2, worker_timeout=20)
    worker.start()
    start = time.monotonic()
    try:
        task.send_with_options(delay=150)
        assert done.wait(10)
        broker.join("test", timeout=5000)
        assert len(attempts) == 2
        assert attempts[0] - start >= 0.12
    finally:
        worker.stop(timeout=5000)


def test_locked_head_does_not_block_next_job(broker):
    broker.enqueue(msg())
    broker.enqueue(msg())
    with broker.engine.begin() as c:
        locked = c.execute(
            text(f"SELECT TOP (1) delivery_id FROM {broker.table} WITH (UPDLOCK, ROWLOCK) ORDER BY position")
        ).scalar_one()
        with ThreadPoolExecutor(max_workers=1) as pool:
            claimed = pool.submit(broker.claim, "test", str(uuid4())).result(timeout=5)
        assert claimed is not None
        assert claimed.delivery_id != locked


def test_abandoned_consumer_recovers_without_reaper(broker):
    broker.enqueue(msg())
    c = broker.consume("test")
    m = next(c)
    c.close()
    new_token = str(uuid4())
    deadline = time.monotonic() + 8
    recovered = None
    while recovered is None and time.monotonic() < deadline:
        recovered = broker.claim("test", new_token)
        if recovered is None:
            time.sleep(0.1)
    assert str(recovered.delivery_id) == m.mssql_delivery_id
    assert broker.settle(m.mssql_delivery_id, c.token, "ack") == 0
    assert broker.settle(m.mssql_delivery_id, new_token, "ack") == 1


def test_redelivery_to_same_consumer_has_new_epoch(broker):
    broker.enqueue(msg())
    c = broker.consume("test", prefetch=2)
    old = next(c)
    with broker.engine.begin() as connection:
        connection.execute(text(f"UPDATE {broker.table} SET lease_until=DATEADD(second,-1,SYSUTCDATETIME())"))
    new = next(c)
    assert new.mssql_delivery_id == old.mssql_delivery_id
    assert new.mssql_lease_token != old.mssql_lease_token
    c.ack(old)
    assert new.mssql_delivery_id in c.outstanding
    c.ack(new)
    c.close()
    broker.join("test", timeout=500)
