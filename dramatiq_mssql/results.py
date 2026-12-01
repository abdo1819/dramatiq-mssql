"""Optional SQL Server result backend using Dramatiq's result envelope."""

from dramatiq.results.backend import ResultBackend, Missing
from sqlalchemy import text

from .broker import identifier


class MSSQLBackend(ResultBackend):
    def __init__(self, *, broker, table="dramatiq_results", namespace="dramatiq-results", encoder=None):
        super().__init__(namespace=namespace, encoder=encoder)
        self.broker = broker
        self.table = f"[{broker.schema_name}].[{identifier(table)}]"

    def create_schema(self):
        with self.broker.transaction() as c:
            result = c.execute(
                text("""DECLARE @r int;
EXEC @r=sys.sp_getapplock @Resource=:resource,@LockMode='Exclusive',@LockOwner='Transaction',@LockTimeout=15000;
SELECT @r;"""),
                dict(resource=f"dramatiq-mssql:{self.table}"),
            ).scalar_one()
            if result < 0:
                raise RuntimeError("Could not acquire result schema lock")
            c.execute(
                text(f"""IF OBJECT_ID(N'{self.table}',N'U') IS NULL
BEGIN
 CREATE TABLE {self.table} (message_key char(32) PRIMARY KEY,payload varbinary(max) NOT NULL,expires_at datetime2 NOT NULL);
 CREATE INDEX ix_result_expiry ON {self.table}(expires_at);
END""")
            )

    def _get(self, message_key):
        with self.broker.transaction() as c:
            value = c.execute(
                text(f"SELECT payload FROM {self.table} WHERE message_key=:key AND expires_at>SYSUTCDATETIME()"),
                dict(key=message_key),
            ).scalar()
        return Missing if value is None else self.encoder.decode(bytes(value))

    def _store(self, message_key, result, ttl):
        if not isinstance(ttl, int) or not 0 <= ttl <= 2_147_483_647:
            raise ValueError("ttl must be integer milliseconds within SQL DATEADD range")
        payload = self.encoder.encode(result)
        if len(payload) > self.broker.max_payload_bytes:
            raise ValueError("Result exceeds max_payload_bytes")
        with self.broker.transaction() as c:
            # Serialize insert/update for one key. Avoid MERGE races and never
            # hold this transaction across actor execution.
            c.execute(
                text(f"""IF EXISTS(SELECT 1 FROM {self.table} WITH(UPDLOCK,HOLDLOCK) WHERE message_key=:key)
 UPDATE {self.table} SET payload=:payload,expires_at=DATEADD(millisecond,:ttl,SYSUTCDATETIME()) WHERE message_key=:key;
ELSE
 INSERT INTO {self.table}(message_key,payload,expires_at) VALUES(:key,:payload,DATEADD(millisecond,:ttl,SYSUTCDATETIME()));"""),
                dict(key=message_key, payload=payload, ttl=ttl),
            )

    def purge(self, *, batch_size=1000):
        if not isinstance(batch_size, int) or not 1 <= batch_size <= 10000:
            raise ValueError("batch_size must be between 1 and 10000")
        with self.broker.transaction() as c:
            return c.execute(
                text(f"DELETE TOP (:batch) FROM {self.table} WHERE expires_at <= SYSUTCDATETIME()"),
                dict(batch=batch_size),
            ).rowcount
