"""Durable SQL Server transport for Dramatiq.

Connections and threads are acquired lazily, including after a worker fork.
"""

from collections import deque
from contextlib import contextmanager
import logging
import math
import os
import random
import re
import threading
import time
import weakref
from uuid import uuid4

from dramatiq.broker import Broker, Consumer, MessageProxy
from dramatiq.common import current_millis, dq_name
from dramatiq.errors import ConnectionClosed, QueueJoinTimeout
from dramatiq.message import Message
from sqlalchemy import bindparam, create_engine, text
from sqlalchemy.exc import DBAPIError

logger = logging.getLogger(__name__)
MAX_DELAY = 2_147_483_647


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,99}", value):
        raise ValueError("SQL identifiers must contain 1–100 ASCII letters, digits or underscores")
    return value


def positive(value, name):
    if isinstance(value, bool) or not isinstance(value, (float, int)) or not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be positive and finite")
    return value


class MSSQLBroker(Broker):
    """A SQLAlchemy/pyodbc broker with transactional enqueue and leased claims.

    Worker operations use READ COMMITTED even when RCSI is enabled. Caller-owned
    enqueue connections retain their isolation, transaction and commit ownership.
    """

    def __init__(
        self,
        *,
        url=None,
        engine=None,
        schema="dbo",
        table="dramatiq_messages",
        lease_seconds=60,
        heartbeat_seconds=15,
        poll_interval=0.05,
        max_poll_interval=1.0,
        batch_size=64,
        query_timeout=15,
        max_payload_bytes=16 * 1024 * 1024,
        middleware=None,
    ):
        if (url is None) == (engine is None):
            raise ValueError("Supply exactly one of url or engine")
        identifier(schema)
        identifier(table)
        positive(lease_seconds, "lease_seconds")
        positive(heartbeat_seconds, "heartbeat_seconds")
        positive(poll_interval, "poll_interval")
        positive(max_poll_interval, "max_poll_interval")
        if heartbeat_seconds >= lease_seconds / 2:
            raise ValueError("heartbeat_seconds must be less than half the lease")
        if lease_seconds > MAX_DELAY / 1000:
            raise ValueError("lease_seconds exceeds SQL DATEADD range")
        for value, name, limit in (
            (batch_size, "batch_size", 500),
            (query_timeout, "query_timeout", 3600),
            (max_payload_bytes, "max_payload_bytes", 1_000_000_000),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= limit:
                raise ValueError(f"{name} must be an integer between 1 and {limit}")
        if max_poll_interval < poll_interval:
            raise ValueError("max_poll_interval must be >= poll_interval")
        self.engine = engine if engine is not None else create_engine(url, pool_pre_ping=True, hide_parameters=True)
        if self.engine.dialect.name != "mssql":
            raise ValueError("Only SQL Server engines are supported")
        self._owns_engine = engine is None
        self.table = f"[{schema}].[{table}]"
        self.schema_name, self.table_name = schema, table
        self.lease_seconds, self.heartbeat_seconds = lease_seconds, heartbeat_seconds
        self.poll_interval, self.max_poll_interval = poll_interval, max_poll_interval
        self.batch_size, self.query_timeout = batch_size, query_timeout
        self.max_payload_bytes = max_payload_bytes
        self._pid = os.getpid()
        self._consumers = weakref.WeakSet()
        super().__init__(middleware=middleware)
        self.actor_options.add("broker_priority")

    def _after_fork(self):
        if self._pid != os.getpid():
            # Drop only the child's pool references: never close parent sockets.
            self.engine.dispose(close=False)
            self._consumers = weakref.WeakSet()
            self._pid = os.getpid()

    @contextmanager
    def transaction(self):
        self._after_fork()
        try:
            with self.engine.connect().execution_options(isolation_level="READ COMMITTED") as c:
                raw = c.connection.driver_connection
                if hasattr(raw, "timeout"):
                    raw.timeout = self.query_timeout
                with c.begin():
                    yield c
        except DBAPIError as exc:
            # Do not expose connection strings or SQL parameters through logs.
            # Never automatically retry an ambiguous enqueue commit.
            state = getattr(exc.orig, "args", (None,))[0]
            suffix = f" ({state})" if isinstance(state, str) and re.fullmatch(r"[A-Z0-9]{5}", state) else ""
            raise ConnectionClosed("SQL Server operation failed" + suffix) from None

    def create_schema(self):
        """Idempotently provision/upgrade schema under a transaction-owned lock.

        Upgrades the 0.1 prototype in place; explicit administrative operation.
        Existing custom schemas must already exist. Workers need DML only.
        """
        with self.transaction() as c:
            lock = c.execute(
                text("""DECLARE @r int;
EXEC @r=sys.sp_getapplock @Resource=:resource,@LockMode='Exclusive',
 @LockOwner='Transaction',@LockTimeout=15000;
SELECT @r;"""),
                dict(resource=f"dramatiq-mssql:{self.table}"),
            ).scalar_one()
            if lock < 0:
                raise RuntimeError("Could not acquire schema migration lock")
            c.execute(
                text(f"""
IF OBJECT_ID(N'{self.table}', N'U') IS NULL
BEGIN
 CREATE TABLE {self.table} (
  position bigint IDENTITY PRIMARY KEY,
  delivery_id uniqueidentifier NOT NULL UNIQUE,
  queue_name nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
  payload varbinary(max) NOT NULL,
  state varchar(8) NOT NULL DEFAULT 'ready' CHECK(state IN ('ready','leased','dead')),
  lease_token uniqueidentifier NULL,
  lease_until datetime2 NULL,
  available_at datetime2 NOT NULL DEFAULT SYSUTCDATETIME(),
  priority int NOT NULL DEFAULT 0,
  created_at datetime2 NOT NULL DEFAULT SYSUTCDATETIME(),
  dead_at datetime2 NULL
 );
END
""")
            )
            # Separate batches are required for SQL Server column-name binding.
            if not c.execute(text("SELECT COL_LENGTH(:table,'available_at')"), dict(table=self.table)).scalar():
                c.execute(
                    text(
                        f"ALTER TABLE {self.table} ADD available_at datetime2 NOT NULL DEFAULT SYSUTCDATETIME() WITH VALUES"
                    )
                )
            if not c.execute(text("SELECT COL_LENGTH(:table,'priority')"), dict(table=self.table)).scalar():
                c.execute(text(f"ALTER TABLE {self.table} ADD priority int NOT NULL DEFAULT 0 WITH VALUES"))
            collation = c.execute(
                text("SELECT collation_name FROM sys.columns WHERE object_id=OBJECT_ID(:table) AND name='queue_name'"),
                dict(table=self.table),
            ).scalar_one()
            if collation != "Latin1_General_100_BIN2":
                for index in ("ix_claim", "ix_ready_v2"):
                    c.execute(
                        text(
                            f"IF EXISTS(SELECT 1 FROM sys.indexes WHERE object_id=OBJECT_ID(N'{self.table}') AND name='{index}') DROP INDEX [{index}] ON {self.table}"
                        )
                    )
                c.execute(
                    text(
                        f"ALTER TABLE {self.table} ALTER COLUMN queue_name nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL"
                    )
                )
            c.execute(
                text(f"""
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id=OBJECT_ID(N'{self.table}') AND name='ix_ready_v2')
 CREATE INDEX ix_ready_v2 ON {self.table}(queue_name,state,priority DESC,available_at,position) INCLUDE(lease_until);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id=OBJECT_ID(N'{self.table}') AND name='ix_lease_v2')
 CREATE INDEX ix_lease_v2 ON {self.table}(lease_token) INCLUDE(lease_until,state);
""")
            )

    def declare_queue(self, queue_name):
        if not isinstance(queue_name, str) or not queue_name or len(queue_name) > 125:
            raise ValueError("Queue names must contain 1–125 characters")
        if queue_name not in self.queues:
            self.emit_before("declare_queue", queue_name)
            self.queues[queue_name] = True
            self.emit_after("declare_queue", queue_name)
            self.delay_queues.add(dq_name(queue_name))
            self.emit_after("declare_delay_queue", dq_name(queue_name))

    def enqueue(self, message, *, delay=None, connection=None):
        """Insert a delivery; supplied connections are never committed here.

        after_enqueue reports insertion, not the caller's later commit.
        Enqueue is deliberately not retried after connection errors.
        """
        if delay is not None and (isinstance(delay, bool) or not isinstance(delay, int) or not 0 <= delay <= MAX_DELAY):
            raise ValueError(f"delay must be an integer from 0 to {MAX_DELAY} milliseconds")
        if delay is not None:
            message = message.copy(queue_name=dq_name(message.queue_name), options={"eta": current_millis() + delay})
        if not message.queue_name or len(message.queue_name) > 128:
            raise ValueError("Queue name must contain 1–128 characters")
        priority = message.options.get("broker_priority", 0)
        if (
            isinstance(priority, bool)
            or not isinstance(priority, int)
            or not -2_147_483_648 <= priority <= 2_147_483_647
        ):
            raise ValueError("broker_priority must be a signed 32-bit integer; higher runs first")
        self.emit_before("enqueue", message, delay)
        payload = message.encode()
        if len(payload) > self.max_payload_bytes:
            raise ValueError("Encoded message exceeds max_payload_bytes")
        params = dict(id=str(uuid4()), queue=message.queue_name, payload=payload, delay=delay or 0, priority=priority)
        statement = text(
            f"INSERT INTO {self.table}(delivery_id,queue_name,payload,available_at,priority) VALUES (:id,:queue,:payload,DATEADD(millisecond,:delay,SYSUTCDATETIME()),:priority)"
        )
        if connection is not None:
            if (
                connection.dialect.name != "mssql"
                or not connection.in_transaction()
                or connection.get_isolation_level() == "AUTOCOMMIT"
                or connection.get_execution_options().get("isolation_level") == "AUTOCOMMIT"
            ):
                raise ValueError("A transactional SQL Server connection is required")
            connection.execute(statement, params)
        else:
            with self.transaction() as c:
                c.execute(statement, params)
        self.emit_after("enqueue", message, delay)
        return message

    def consume(self, queue_name, prefetch=1, timeout=30000):
        self._after_fork()
        consumer = MSSQLConsumer(self, queue_name, prefetch, timeout)
        self._consumers.add(consumer)
        return consumer

    def claim_many(self, queue, count, *, token=None):
        count = min(count, self.batch_size)
        if count < 1:
            return []
        # READCOMMITTEDLOCK makes READPAST valid under RCSI. ROWLOCK cannot
        # be combined with READCOMMITTEDLOCK (same granularity hint group).
        with self.transaction() as c:
            return c.execute(
                text(f"""
;WITH candidates AS (
 SELECT TOP (:count) * FROM {self.table} WITH (UPDLOCK, READPAST, READCOMMITTEDLOCK)
 WHERE queue_name=:queue AND available_at <= SYSUTCDATETIME() AND
 (state='ready' OR (state='leased' AND lease_until < SYSUTCDATETIME()))
 ORDER BY priority DESC,available_at,position
)
UPDATE candidates SET state='leased', lease_token=COALESCE(CONVERT(uniqueidentifier,:token),NEWID()),
 lease_until=DATEADD(millisecond,:lease,SYSUTCDATETIME())
OUTPUT inserted.delivery_id,inserted.payload,inserted.lease_token,inserted.position,inserted.priority,inserted.available_at;
"""),
                dict(count=count, queue=queue, token=token, lease=int(self.lease_seconds * 1000)),
            ).all()

    def claim(self, queue, token):
        rows = self.claim_many(queue, 1, token=token)
        return rows[0] if rows else None

    def settle(self, delivery, token, action):
        commands = {
            "ack": f"DELETE FROM {self.table}",
            "nack": f"UPDATE {self.table} SET state='dead',dead_at=SYSUTCDATETIME(),lease_token=NULL,lease_until=NULL",
            "requeue": f"UPDATE {self.table} SET state='ready',lease_token=NULL,lease_until=NULL",
        }
        if action not in commands:
            raise ValueError("Unknown settlement action")
        with self.transaction() as c:
            return c.execute(
                text(
                    commands[action]
                    + " WHERE delivery_id=:id AND state='leased' AND lease_token=:token AND lease_until >= SYSUTCDATETIME()"
                ),
                dict(id=delivery, token=token),
            ).rowcount

    def renew_many(self, tokens):
        renewed = set()
        tokens = list(tokens)
        for offset in range(0, len(tokens), 500):
            statement = text(
                f"UPDATE {self.table} SET lease_until=DATEADD(millisecond,:lease,SYSUTCDATETIME()) OUTPUT inserted.lease_token WHERE state='leased' AND lease_token IN :tokens AND lease_until >= SYSUTCDATETIME()"
            ).bindparams(bindparam("tokens", expanding=True))
            with self.transaction() as c:
                renewed.update(
                    str(v)
                    for v in c.execute(
                        statement, dict(lease=int(self.lease_seconds * 1000), tokens=tokens[offset : offset + 500])
                    ).scalars()
                )
        return renewed

    def renew(self, token):
        return self.renew_many([token])

    def flush(self, queue_name):
        with self.transaction() as c:
            c.execute(
                text(f"DELETE FROM {self.table} WHERE queue_name IN (:q,:dq)"),
                dict(q=queue_name, dq=dq_name(queue_name)),
            )

    def join(self, queue_name, *, timeout=None):
        deadline = None if timeout is None else time.monotonic() + timeout / 1000
        while True:
            with self.transaction() as c:
                count = c.execute(
                    text(f"SELECT COUNT_BIG(*) FROM {self.table} WHERE queue_name IN (:q,:dq) AND state <> 'dead'"),
                    dict(q=queue_name, dq=dq_name(queue_name)),
                ).scalar_one()
            if not count:
                return
            if deadline is not None and time.monotonic() >= deadline:
                raise QueueJoinTimeout(queue_name)
            time.sleep(self.poll_interval)

    def stats(self):
        """Payload-free queue metrics; timestamps are based on database time."""
        with self.transaction() as c:
            return [
                dict(row)
                for row in c.execute(
                    text(f"""SELECT queue_name,state,COUNT_BIG(*) AS messages,
MAX(CASE WHEN state='ready' AND available_at<=SYSUTCDATETIME() THEN DATEDIFF_BIG(millisecond,available_at,SYSUTCDATETIME()) ELSE 0 END) AS oldest_ready_ms,
SUM(CONVERT(bigint,CASE WHEN state='leased' AND lease_until<SYSUTCDATETIME() THEN 1 ELSE 0 END)) AS expired_leases
FROM {self.table} GROUP BY queue_name,state""")
                ).mappings()
            ]

    def purge_dead(self, *, retention_seconds=604800, batch_size=1000):
        if (
            not isinstance(retention_seconds, int)
            or not 0 <= retention_seconds <= MAX_DELAY
            or not isinstance(batch_size, int)
            or not 1 <= batch_size <= 10000
        ):
            raise ValueError("Invalid retention or batch size")
        with self.transaction() as c:
            return c.execute(
                text(
                    f"DELETE TOP (:batch) FROM {self.table} WHERE state='dead' AND dead_at < DATEADD(second,-:age,SYSUTCDATETIME())"
                ),
                dict(batch=batch_size, age=retention_seconds),
            ).rowcount

    def close(self):
        self._after_fork()
        for consumer in list(self._consumers):
            consumer.close()
        if self._owns_engine:
            self.engine.dispose()


class MSSQLConsumer(Consumer):
    def __init__(self, broker, queue, prefetch, timeout):
        if not isinstance(prefetch, int) or prefetch < 1 or not isinstance(timeout, int) or timeout < 0:
            raise ValueError("Invalid consumer settings")
        self.broker, self.queue, self.prefetch, self.timeout = broker, queue, prefetch, timeout
        self.token = str(uuid4())  # diagnostic consumer identity, not a lease token
        self.outstanding = {}
        self.cache = deque()
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.thread = None
        self.misses = 0

    def _heartbeat(self):
        while not self.stop.wait(self.broker.heartbeat_seconds):
            with self.lock:
                tokens = set(self.outstanding.values())
            try:
                renewed = self.broker.renew_many(tokens)
            except ConnectionClosed:
                logger.warning("SQL lease renewal failed; deliveries may expire")
                continue
            lost = tokens - renewed
            if lost:
                with self.lock:
                    self.outstanding = {k: v for k, v in self.outstanding.items() if v not in lost}
                logger.warning("Lost ownership of %d SQL deliveries", len(lost))

    def __next__(self):
        if self.stop.is_set():
            return None
        if self.thread is None:
            self.thread = threading.Thread(target=self._heartbeat, daemon=True, name="mssql-lease-heartbeat")
            self.thread.start()
        elif not self.thread.is_alive():
            raise ConnectionClosed("Lease renewal thread stopped")
        if not self.cache:
            with self.lock:
                capacity = self.prefetch - len(self.outstanding)
            if capacity > 0:
                rows = self.broker.claim_many(self.queue, capacity)
                # OUTPUT does not guarantee ordering; recover selected FIFO order.
                rows = sorted(rows, key=lambda r: (-r.priority, r.available_at, r.position))
                with self.lock:
                    for row in rows:
                        self.outstanding[str(row.delivery_id)] = str(row.lease_token)
                self.cache.extend(rows)
        while self.cache:
            row = self.cache.popleft()
            delivery, token = str(row.delivery_id), str(row.lease_token)
            with self.lock:
                if self.outstanding.get(delivery) != token:
                    continue
            try:
                decoded = Message.decode(bytes(row.payload))
                if self.queue.endswith(".DQ"):
                    # SQL server time has already enforced availability. Avoid
                    # delaying again due to clock skew between producer/worker.
                    decoded = decoded.copy(options={"eta": 0})
                message = MessageProxy(decoded)
            except Exception:
                self.broker.settle(delivery, token, "nack")
                with self.lock:
                    self.outstanding.pop(delivery, None)
                logger.warning("Dead-lettered malformed SQL delivery %s", delivery)
                continue
            message.mssql_delivery_id, message.mssql_lease_token = delivery, token
            self.misses = 0
            return message
        # Bounded adaptive polling reduces idle database traffic. Stop is
        # interruptible; timeout retains Dramatiq's millisecond contract.
        self.misses = min(self.misses + 1, 20)
        interval = min(self.broker.max_poll_interval, self.broker.poll_interval * 2 ** (self.misses - 1))
        self.stop.wait(min(self.timeout / 1000, interval * random.uniform(0.8, 1.0)))
        return None

    def _settle(self, message, action):
        self.broker.settle(message.mssql_delivery_id, message.mssql_lease_token, action)
        with self.lock:
            if self.outstanding.get(message.mssql_delivery_id) == message.mssql_lease_token:
                self.outstanding.pop(message.mssql_delivery_id, None)

    def ack(self, message):
        self._settle(message, "ack")

    def nack(self, message):
        self._settle(message, "nack")

    def requeue(self, messages):
        for message in messages:
            self._settle(message, "requeue")

    def close(self):
        self.stop.set()
        if self.thread and self.thread is not threading.current_thread():
            self.thread.join(timeout=self.broker.query_timeout + 1)
        # Cached claims can be released immediately: they were never yielded.
        while self.cache:
            row = self.cache.popleft()
            self.broker.settle(str(row.delivery_id), str(row.lease_token), "requeue")
        # Yielded work may still be executing: let its lease expire, never
        # release it early merely because the consumer is shutting down.
