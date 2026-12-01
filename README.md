# dramatiq-mssql

Experimental SQL Server broker for Dramatiq. Jobs are SQL rows: workers claim them directly, without Redis, RabbitMQ, or an outbox publisher. This repository is independent of COE-CORE; no application migration is included.

Requires Python 3.10+, SQLAlchemy 2, pyodbc, and Microsoft ODBC Driver 18. The current validation environment is Python 3.13 and the installed Dramatiq version; broader compatibility is not yet certified.

```bash
pip install -e '.[test]'
```

```python
import os
import dramatiq
from dramatiq_mssql import MSSQLBroker

broker = MSSQLBroker(url=os.environ['DATABASE_URL'])
# Run once during deployment, not concurrently across worker startups.
broker.create_schema()
dramatiq.set_broker(broker)

@dramatiq.actor(max_retries=3)
def process_document(document_id):
    print(document_id)
```

Start with `dramatiq tasks` (where the example is saved as tasks.py). Actors use standard `.send()` and `.send_with_options(delay=...)`. Retries, actors, middleware, and worker execution remain Dramatiq responsibilities.

## Transactional publication

```python
with application_engine.begin() as connection:
    connection.execute(business_update, parameters)
    broker.enqueue(process_document.message(document_id), connection=connection)
```

Use a SQLAlchemy Connection from the same database containing the broker table. For a SQLAlchemy Session use `session.connection()` inside its managed transaction. The broker never commits or rolls back a caller-owned connection. Middleware `after_enqueue` runs after INSERT, before the application's eventual commit; middleware with external side effects needs care. `.send()` uses a separate transaction: use the explicit connection API when atomic business writes are required. Autocommit connections and SNAPSHOT/SERIALIZABLE transactions are unsupported for queue claiming; worker engines must use READ COMMITTED isolation.

## Semantics and limits

- At-least-once execution. A delivery has its own UUID; retrying the same logical Dramatiq message creates a distinct delivery.
- Atomic ordered TOP/UPDATE/OUTPUT claims use UPDLOCK, READPAST, READCOMMITTEDLOCK. RCSI ON and OFF are supported. No transaction is held open while an actor runs. SQL database time determines leases.
- Each claim has a fresh ownership token; each consumer has a heartbeat thread renewing its outstanding claims. Ack, nack, requeue, and renewal are fenced by both token and unexpired lease. Expired work is reclaimed by a future consumer; no publisher or periodic reaper is required.
- Heartbeats include prefetched and executing work. A consumer process crash stops renewal. A hung actor with a healthy heartbeat still needs Dramatiq time limits or external monitoring. Lease expiry can overlap external side effects: actors must be idempotent.
- Prefetch bounds outstanding work. This first implementation claims one row per round trip rather than batching, prioritizing a small correct baseline over maximum throughput.
- Delays follow Dramatiq's DQ/eta protocol. Its consumer manages the ETA and moves messages to the execution queue. Very large delayed backlogs may occupy prefetch slots; database-native scheduled delivery is future work.
- Terminal rejected messages are retained as `dead`; call `purge_dead()` periodically. Ack deletes successful messages. Business audit history belongs in application tables.
- Connections are borrowed per operation; heartbeat connections are never shared with consumer threads. Pool size must allow simultaneous heartbeats and claims. Configure ODBC login/query timeouts and database permissions for your environment.
- Provision schema explicitly. Custom schemas must already exist. Concurrent provisioning, schema migrations, result backends, queue-global priority, batch claims, and exactly-once side effects are not implemented.
- Do not carry pooled SQL connections across fork. Create the engine in each child or call `engine.dispose(close=False)` in a child-init hook before SQL use. Broker construction performs no connection I/O, but provisioning in the parent does.
- Errors are surfaced as Dramatiq connection errors. Ambiguous commits are not blindly retried. A failed enqueue may have committed: applications needing deduplicated submissions need a business idempotency key.
- READPAST skips row locks, not page locks; this is not a guarantee of nonblocking behavior. READCOMMITTEDLOCK and ROWLOCK cannot be combined (same granularity hint group). Test indexes, RCSI, and lock escalation against production workloads.

## Tests

Set `MSSQL_TEST_URL` to a SQLAlchemy pyodbc URL for a disposable SQL Server database, then run `python -m pytest -q`. Tests create and drop uniquely named broker tables. Without the URL only validation tests run; integration tests explicitly skip.

Coverage includes same-transaction rollback, concurrent consumers, skipping a locked head, duplicate logical IDs, abandoned delivery recovery, stale acknowledgement fencing, heartbeat renewal beyond lease length, prefetch, requeue, dead-letter cleanup, and a real Dramatiq Worker exercising retry and delayed execution. Run against RCSI ON and OFF. Load/fault testing and a version compatibility matrix remain required before production adoption.

See [DESIGN.md](DESIGN.md) for source review and tradeoffs.
