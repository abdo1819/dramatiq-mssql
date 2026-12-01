# Design and source review

This is an independently written prototype using Dramatiq's public Broker/Consumer API. Upstream code was studied for behavior, not copied into this package.

## Redis review

Reviewed the installed `dramatiq.brokers.redis` implementation and its `redis/dispatch.lua`, plus upstream [RedisBroker](https://github.com/Bogdanp/dramatiq/blob/master/dramatiq/brokers/redis.py) and [dispatch.lua](https://github.com/Bogdanp/dramatiq/blob/master/dramatiq/brokers/redis/dispatch.lua).

Redis atomically moves queued IDs into worker-owned acknowledgement sets using Lua. Every enqueue has a transport UUID independent of the logical message ID, allowing retries to coexist with the original delivery. Ack/nack require membership in the owner's acknowledgement set. Commands update worker heartbeats; probabilistic maintenance requeues deliveries belonging to dead workers and purges old dead letters. Consumers bound prefetch and normalize delays using Dramatiq's DQ/eta protocol.

Adopted: distinct delivery IDs, atomic claim, owner-fenced settlement, bounded outstanding work, DQ protocol, explicit requeue, connection errors, terminal dead letters. Changed: SQL server time and per-consumer leases replace process heartbeat sets; expired leases are eligible during claim, eliminating probabilistic maintenance for crash recovery. Dead-letter cleanup remains an explicit bounded operation. Adaptive polling and batch fetch remain optimizations to evaluate.

## RabbitMQ review

Reviewed [RabbitmqBroker](https://github.com/Bogdanp/dramatiq/blob/master/dramatiq/brokers/rabbitmq.py): consumer acknowledgements, prefetch, connection-scoped delivery tags, persistent messages and optional publisher confirms. SQL commit substitutes for broker confirmation; a caller-owned transaction gives stronger business-write coupling than a separate confirmed network publication. A token binds settlement to a consumer delivery ownership epoch, serving the role of a scoped delivery tag. SQL is not expected to match RabbitMQ's routing, throughput, or broker management features.

## PostgreSQL review

Reviewed [dramatiq-postgres](https://github.com/danielgatis/dramatiq-postgres), particularly `dramatiq_postgres/broker.py`: SQL atomic claims, heartbeat recovery, polling safety net, optional LISTEN/NOTIFY, and Dramatiq consumer integration. The reviewed clone's exact commit is recorded in VALIDATION.md. SQL Server has no equivalent assumed here for PostgreSQL LISTEN/NOTIFY or FOR UPDATE SKIP LOCKED. Polling is deliberate. Direct transactional enqueue accepts the business connection explicitly.

## Microsoft concurrency guidance

[Table hints](https://learn.microsoft.com/en-us/sql/t-sql/queries/hints-transact-sql-table) describes READPAST work queues and RCSI restrictions. The claim uses READCOMMITTEDLOCK to support RCSI, UPDLOCK to reserve the selected candidate, and one UPDATE with OUTPUT to return the claimed row. READCOMMITTEDLOCK and ROWLOCK are in the same granularity hint group and must not be combined. READPAST does not skip page locks; indexes and short transactions are still necessary.

[UPDATE / OUTPUT](https://learn.microsoft.com/en-us/sql/t-sql/queries/update-transact-sql) supports returning modified row data without a separate read-before-write race. [Locking and row versioning](https://learn.microsoft.com/en-us/sql/relational-databases/sql-server-transaction-locking-and-row-versioning-guide) explains isolation and lock escalation tradeoffs. Worker connections require READ COMMITTED. Business transactions can enqueue independently of worker claims; no transaction spans execution of external work.

## Scope and adoption

The queue transport is compact. COE's domain-specific cancellation, workflow ownership, progress events and external-side-effect safety still belong in the application. Replacing its outbox requires a separate reviewed migration; this prototype changes none of those contracts. A results backend is intentionally outside the first transport baseline.

Next production gates: real process-kill tests, simulated connection losses including ambiguous commits, package testing across declared Python/Dramatiq versions, deadlock/load measurements, fork-safe initialization automation, deployment health monitoring, and schema migration policy. Do not describe the initial functional test pass as production certification.
