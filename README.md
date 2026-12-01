# dramatiq-mssql

A SQL Server and Azure SQL transport and result backend for Dramatiq. Enqueue jobs in the same transaction as business data, then let standard Dramatiq workers execute them. No Redis, RabbitMQ, or separate outbox publisher is required for job delivery.

Published prerelease **0.2.0rc1** on [PyPI](https://pypi.org/project/dramatiq-mssql/0.2.0rc1/). Functional/failure tests run against real SQL Server; measured performance and the exact tested versions are recorded in [VALIDATION.md](VALIDATION.md). This is an independent third-party integration, not an official Dramatiq broker.

## Install and start

Python 3.10+, Microsoft ODBC Driver 18, SQLAlchemy 2 and pyodbc are required. SQL Server 2019+ / Azure SQL Database / Azure SQL Managed Instance are targeted; see validation for environments actually exercised.

```bash
python -m pip install dramatiq-mssql==0.2.0rc1
# Before publication, install the local checkout instead:
python -m pip install -e .
```

Set `MSSQL_BROKER_URL` to a SQLAlchemy `mssql+pyodbc` URL. Use a properly escaped URL or SQLAlchemy `URL.create()`; never commit credentials. Install Microsoft's ODBC driver separately. Configure encrypted connections and certificate verification for production.

Provision with a database principal allowed to create/alter tables and indexes:

```bash
dramatiq-mssql init --results
```

Save the following as `tasks.py`:

```python
import os
import dramatiq
from dramatiq_mssql import MSSQLBroker

broker = MSSQLBroker(url=os.environ["MSSQL_BROKER_URL"])
dramatiq.set_broker(broker)


@dramatiq.actor(max_retries=3)
def process_document(document_id):
    print(document_id)
```

```bash
dramatiq tasks
```

Submit with `process_document.send(document_id)`. Delayed messages use `send_with_options(args=(document_id,), delay=5000)`. Dramatiq supplies retries, pipelines, actor middleware and execution concurrency. Broker priority is separate from Dramatiq's actor priority: higher `broker_priority` values are claimed first, with no starvation guarantee.

## Atomic business writes

```python
with application_engine.begin() as connection:
    connection.execute(business_update, parameters)
    broker.enqueue(process_document.message(document_id), connection=connection)
```

Both the business tables and broker table must be in the database reached by that connection. For a SQLAlchemy Session, use `session.connection()` within its transaction. The broker does not commit, roll back, change isolation, or close caller-owned connections. Autocommit connections are rejected. `.send()` opens an independent transaction; use explicit `connection=` for atomic business writes.

Middleware `after_enqueue` observes an INSERT, not a caller's later commit. Middleware doing external work must account for rollback. There are no automatic retries on enqueue connection errors: a disconnected commit may have succeeded. Use application idempotency keys when deduplicating submissions is required.

## Results

```python
from dramatiq.results import Results
from dramatiq_mssql import MSSQLBackend

backend = MSSQLBackend(broker=broker)
broker.add_middleware(Results(backend=backend))
# Mark relevant actors store_results=True.
# message.get_result(backend=backend, block=True, timeout=10000)
```

Provision the results table with `init --results` or `backend.create_schema()`. Results have TTLs and support Dramatiq exception envelopes. Expired results are invisible immediately and physically removed by periodic maintenance. Different brokers sharing a result table should use distinct result namespaces where appropriate.

## Consumption, scheduling and recovery

- Workers atomically claim batches using `UPDATE ... OUTPUT` with `UPDLOCK`, `READPAST`, and `READCOMMITTEDLOCK`. RCSI ON and OFF are supported. Execution happens outside SQL transactions.
- Every delivery and every ownership epoch has its own identifier. Ack/nack/requeue/renewal require current unexpired ownership; stale acknowledgements cannot delete a newer delivery.
- Consumer heartbeat threads renew all outstanding claims in bounded batches. Killing a worker stops renewal; another consumer can reclaim expired work without a separate reaper.
- Delayed messages remain unclaimed in SQL until database time reaches their availability. Future messages therefore do not fill worker prefetch slots. Dramatiq's DQ protocol is retained for worker compatibility.
- A worker crash, lease expiry, or disconnect can cause duplicate execution. External side effects must be idempotent. A heartbeat cannot prove that an actor is making progress; use actor time limits and execution monitoring.
- Order is priority, availability and insertion sequence at claim time. Concurrent execution and locked-row skipping do not preserve completion order.

## Why polling? Can SQL Server wait for messages?

A normal SQL table has no portable blocking row-change receive operation. `WAITFOR DELAY` is a timed wait, not an event notification. Query Notifications have subscription and query restrictions and are not a durable job queue.

SQL Server **Service Broker** does provide `WAITFOR RECEIVE`, transactional messages, and native queues. It is available on SQL Server and Azure SQL Managed Instance, but not Azure SQL Database. Its conversation lifecycle, poison handling and transactional receive semantics require a different broker design. Keeping a RECEIVE transaction open across a long external API call is inappropriate; receiving and committing first still requires durable execution recovery. This release deliberately uses the table transport rather than claiming to support Service Broker.

Idle polling backs off with jitter from 50 ms to 1 s by default. At the maximum interval, each idle consumer performs roughly one claim query per second, plus only applicable heartbeat work. Dramatiq may start separate normal and delay consumers for each queue. Tune `poll_interval` and `max_poll_interval` to trade pickup latency against idle database load. These are not execution timeouts.

## Measured performance and deployment recovery

See the [comparison report](validation/REPORT.md), [generated tables](validation/results/SUMMARY.md), and [reproduction guide](validation/README.md). The published version was exercised against durable SQL Server, Redis and RabbitMQ profiles with repeated burst trials, idle measurement, sustained load, SQL read probes, and actual restart/TCP-cutoff scenarios.

The measurements show a substantial speed and SQL-resource tradeoff. This version should not be selected for low-latency, high-rate workloads solely because enqueue is atomic. Compare its measured capacity and pickup latency against your actual requirements. The failure tests also demonstrate duplicate execution after a network cutoff: external effects must remain idempotent.

## Configuration

| Parameter | Default | Meaning |
|---|---:|---|
| `url` / `engine` | required | Exactly one SQLAlchemy URL or engine |
| `schema`, `table` | `dbo`, `dramatiq_messages` | Existing schema and queue table |
| `batch_size` | 64 | Maximum messages per claim; at most 500 |
| `lease_seconds` | 60 | Ownership horizon measured by SQL Server time |
| `heartbeat_seconds` | 15 | Renewal interval; must be less than half the lease |
| `poll_interval` | 0.05 | Initial idle polling interval, seconds |
| `max_poll_interval` | 1.0 | Maximum idle polling interval, seconds |
| `query_timeout` | 15 | pyodbc operation timeout, seconds |
| `max_payload_bytes` | 16 MiB | Maximum encoded message/result size |

SQLAlchemy recommends disabling pyodbc's separate internal pool before creating any connections, so SQLAlchemy controls physical connection lifetimes:

```python
import pyodbc

pyodbc.pooling = False
```

This is application-wide configuration; the library does not change it implicitly. See [SQLAlchemy's pooling guidance](https://docs.sqlalchemy.org/en/20/dialects/mssql.html#pyodbc-pooling-connection-close-behavior).

Use a SQLAlchemy engine with suitable `pool_size`, `max_overflow`, `pool_timeout` and ODBC login timeout. Budget connections for consumers, heartbeats, producers, and result access. The broker sets READ COMMITTED only on its own borrowed operational connections. Passed engines stay owned by the caller. After POSIX fork, the child's inherited pool is replaced without closing parent sockets. Construct consumers after fork.

READPAST skips row locks, not page locks: indexes and short transactions still matter. Do not assume the queue is nonblocking under all SQL workloads. Schema creation is explicit, serialized with `sp_getapplock`, and upgrades the original 0.1 table. Migration may rebuild indexes and take schema locks: back up and quiesce workers before upgrading. Unrecognized custom index dependencies may make migration fail and roll back rather than remove custom objects.

## Operations

```bash
dramatiq-mssql stats
dramatiq-mssql check --max-ready-age-seconds 300
dramatiq-mssql purge --retention-seconds 604800 --results
```

`check` exits 0 for acceptable backlog, 1 for overdue ready work or expired leases, and 2 on an operational error. An empty healthy queue does not prove workers are alive: combine backlog checks with a synthetic task and process/container supervision. CLI output contains no job payloads or connection URLs.

Schedule `purge` periodically. It deletes bounded batches; repeat until no rows are deleted for large backlogs. Successful deliveries are deleted on ack; rejected deliveries remain `dead`. Store business history separately. `flush` is destructive and intended for tests/controlled administration, never routine production health checks.

## Tests, benchmarks and release

```bash
python -m pip install -e '.[test]'
# MSSQL_TEST_URL must point to a disposable database.
python -m pytest --require-mssql --timeout=90 -q
ruff check .
ruff format --check .
python -m build
python -m twine check dist/*
```

Without credentials, integration tests explicitly skip; `--require-mssql` prevents a misleading green run. Tests provision unique tables, use real concurrent consumers and kill real subprocesses. CI defines Python/Dramatiq/SQL Server combinations with RCSI coverage, builds distributions, and checks metadata. The three hosted compatibility jobs passed in the [publication run](https://github.com/abdo1819/dramatiq-mssql/actions/runs/46647126567).

[Benchmark instructions](benchmarks/README.md), [source/design review](DESIGN.md), [release checklist](RELEASING.md), and [change log](CHANGELOG.md) describe evidence and operational boundaries. Distribution upload uses a manually triggered, test-gated trusted-publishing workflow; configure the GitHub `pypi` environment and PyPI publisher before running it. Version 0.2.0rc1 has been uploaded to PyPI; subsequent validation documentation is maintained on main.
