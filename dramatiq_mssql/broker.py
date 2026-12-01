"""SQL Server transport. No SQL connection or thread is created at import time."""
from contextlib import contextmanager
import logging
import re
import threading
import time
from uuid import uuid4

from dramatiq.broker import Broker, Consumer, MessageProxy
from dramatiq.common import current_millis, dq_name
from dramatiq.errors import ConnectionClosed, QueueJoinTimeout
from dramatiq.message import Message
from sqlalchemy import create_engine, text
from sqlalchemy.exc import DBAPIError

logger = logging.getLogger(__name__)


class MSSQLBroker(Broker):
    def __init__(self, *, url=None, engine=None, schema="dbo", table="dramatiq_messages",
                 lease_seconds=60, heartbeat_seconds=15, poll_interval=0.2, middleware=None):
        if (url is None) == (engine is None):
            raise ValueError("Supply exactly one of url or engine")
        for name in (schema, table):
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,99}", name):
                raise ValueError("Invalid SQL identifier")
        if not 0 < heartbeat_seconds < lease_seconds / 2 or poll_interval <= 0:
            raise ValueError("Require 0 < heartbeat < lease/2 and positive polling")
        self.engine = engine or create_engine(url, pool_pre_ping=True)
        self._owns_engine = engine is None
        self.table = f"[{schema}].[{table}]"
        self.lease_seconds = lease_seconds
        self.heartbeat_seconds = heartbeat_seconds
        self.poll_interval = poll_interval
        super().__init__(middleware=middleware)

    @contextmanager
    def transaction(self):
        try:
            with self.engine.begin() as connection:
                yield connection
        except DBAPIError as exc:
            raise ConnectionClosed("SQL Server operation failed") from exc

    def create_schema(self):
        """Explicit provisioning; run once before workers, never during enqueue."""
        t = self.table
        with self.transaction() as c:
            c.execute(text(f"""
IF OBJECT_ID(N'{t}', N'U') IS NULL
BEGIN
 CREATE TABLE {t} (
  position bigint IDENTITY PRIMARY KEY,
  delivery_id uniqueidentifier NOT NULL UNIQUE,
  queue_name nvarchar(128) NOT NULL,
  payload varbinary(max) NOT NULL,
  state varchar(8) NOT NULL DEFAULT 'ready',
  lease_token uniqueidentifier NULL,
  lease_until datetime2 NULL,
  created_at datetime2 NOT NULL DEFAULT SYSUTCDATETIME(),
  dead_at datetime2 NULL,
  CONSTRAINT [{t.split('[')[-1].rstrip(']')}_state] CHECK (state IN ('ready','leased','dead'))
 );
 CREATE INDEX ix_claim ON {t}(queue_name,state,position) INCLUDE(lease_until);
END
"""))

    def declare_queue(self, queue_name):
        if len(queue_name) > 125:
            raise ValueError("Queue name too long")
        if queue_name not in self.queues:
            self.emit_before("declare_queue", queue_name)
            self.queues[queue_name] = True
            self.emit_after("declare_queue", queue_name)
            delayed = dq_name(queue_name)
            self.delay_queues.add(delayed)
            self.emit_after("declare_delay_queue", delayed)

    def enqueue(self, message, *, delay=None, connection=None):
        """Caller-owned connection: insert only, never commit or roll back it.

        Middleware after_enqueue observes an INSERT, not a caller's later commit.
        Delivery IDs are distinct from logical message IDs because retries reuse IDs.
        """
        if delay is not None:
            if delay < 0:
                raise ValueError("Delay cannot be negative")
            message = message.copy(queue_name=dq_name(message.queue_name),
                                   options={"eta": current_millis() + delay})
        if len(message.queue_name) > 128:
            raise ValueError("Queue name too long")
        self.emit_before("enqueue", message, delay)
        params = dict(id=str(uuid4()), queue=message.queue_name, payload=message.encode())
        statement = text(f"INSERT INTO {self.table}(delivery_id,queue_name,payload) VALUES (:id,:queue,:payload)")
        if connection is not None:
            if connection.dialect.name != "mssql" or not connection.in_transaction():
                raise ValueError("A transactional SQL Server connection is required")
            connection.execute(statement, params)
        else:
            with self.transaction() as c:
                c.execute(statement, params)
        self.emit_after("enqueue", message, delay)
        return message

    def consume(self, queue_name, prefetch=1, timeout=30000):
        return MSSQLConsumer(self, queue_name, prefetch, timeout)

    def claim(self, queue, token):
        # READCOMMITTEDLOCK supports READPAST when READ_COMMITTED_SNAPSHOT is ON.
        # Do not combine ROWLOCK with READCOMMITTEDLOCK (same hint group).
        with self.transaction() as c:
            return c.execute(text(f"""
;WITH candidate AS (
 SELECT TOP (1) * FROM {self.table} WITH (UPDLOCK, READPAST, READCOMMITTEDLOCK)
 WHERE queue_name=:queue AND
 (state='ready' OR (state='leased' AND lease_until < SYSUTCDATETIME()))
 ORDER BY position
)
UPDATE candidate SET state='leased', lease_token=:token,
 lease_until=DATEADD(second,:lease,SYSUTCDATETIME())
OUTPUT inserted.delivery_id, inserted.payload;
"""), dict(queue=queue, token=token, lease=self.lease_seconds)).first()

    def settle(self, delivery, token, action):
        commands = {
            "ack": f"DELETE FROM {self.table}",
            "nack": f"UPDATE {self.table} SET state='dead',dead_at=SYSUTCDATETIME(),lease_token=NULL,lease_until=NULL",
            "requeue": f"UPDATE {self.table} SET state='ready',lease_token=NULL,lease_until=NULL",
        }
        with self.transaction() as c:
            return c.execute(text(commands[action] + " WHERE delivery_id=:id AND state='leased' AND lease_token=:token AND lease_until >= SYSUTCDATETIME()"),
                             dict(id=delivery, token=token)).rowcount

    def renew(self, token):
        with self.transaction() as c:
            c.execute(text(f"UPDATE {self.table} SET lease_until=DATEADD(second,:lease,SYSUTCDATETIME()) WHERE state='leased' AND lease_token=:token AND lease_until >= SYSUTCDATETIME()"),
                      dict(lease=self.lease_seconds, token=token))

    def flush(self, queue_name):
        with self.transaction() as c:
            c.execute(text(f"DELETE FROM {self.table} WHERE queue_name IN (:q,:dq)"), dict(q=queue_name,dq=dq_name(queue_name)))

    def join(self, queue_name, *, timeout=None):
        deadline = None if timeout is None else time.monotonic() + timeout / 1000
        while True:
            with self.transaction() as c:
                count = c.execute(text(f"SELECT COUNT_BIG(*) FROM {self.table} WHERE queue_name IN (:q,:dq) AND state <> 'dead'"), dict(q=queue_name,dq=dq_name(queue_name))).scalar_one()
            if not count:
                return
            if deadline is not None and time.monotonic() >= deadline:
                raise QueueJoinTimeout(queue_name)
            time.sleep(self.poll_interval)

    def purge_dead(self, *, retention_seconds=604800, batch_size=1000):
        if retention_seconds < 0 or batch_size < 1:
            raise ValueError("Invalid retention or batch size")
        with self.transaction() as c:
            return c.execute(text(f"DELETE TOP (:batch) FROM {self.table} WHERE state='dead' AND dead_at < DATEADD(second,-:age,SYSUTCDATETIME())"), dict(batch=batch_size,age=retention_seconds)).rowcount

    def close(self):
        if self._owns_engine:
            self.engine.dispose()


class MSSQLConsumer(Consumer):
    def __init__(self, broker, queue, prefetch, timeout):
        if prefetch < 1 or timeout < 0:
            raise ValueError("Invalid consumer settings")
        self.broker, self.queue, self.prefetch, self.timeout = broker, queue, prefetch, timeout
        self.token = str(uuid4())
        self.outstanding = {}
        self.stop = threading.Event()
        self.thread = None

    def _heartbeat(self):
        while not self.stop.wait(self.broker.heartbeat_seconds):
            try:
                for token in list(self.outstanding.values()):
                    self.broker.renew(token)
            except ConnectionClosed:
                logger.warning("SQL heartbeat failed; expired deliveries may be redelivered")

    def __next__(self):
        if self.stop.is_set():
            return None
        if self.thread is None:
            self.thread = threading.Thread(target=self._heartbeat, daemon=True, name="mssql-lease-heartbeat")
            self.thread.start()
        if len(self.outstanding) < self.prefetch:
            token = str(uuid4())
            row = self.broker.claim(self.queue, token)
            if row:
                delivery, payload = row
                try:
                    message = MessageProxy(Message.decode(bytes(payload)))
                except Exception:
                    self.broker.settle(str(delivery), token, "nack")
                    raise
                message.mssql_delivery_id = str(delivery)
                message.mssql_lease_token = token
                self.outstanding[message.mssql_delivery_id] = token
                return message
        self.stop.wait(min(self.broker.poll_interval, self.timeout / 1000))
        return None

    def _settle(self, message, action):
        self.broker.settle(message.mssql_delivery_id, message.mssql_lease_token, action)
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
        if self.thread:
            self.thread.join(timeout=self.broker.heartbeat_seconds)
        # Unsettled messages recover on lease expiry, never immediately while
        # an actor may still be executing during shutdown.
