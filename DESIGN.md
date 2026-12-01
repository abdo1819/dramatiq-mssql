# Design and source review

This is an independently written third-party implementation of Dramatiq's public Broker/Consumer and ResultBackend interfaces. Upstream code was studied for behavior rather than copied. Transport correctness remains distinct from exactly-once external side effects.

## Redis

Reviewed the installed Redis broker and its `redis/dispatch.lua`, plus upstream [RedisBroker](https://github.com/Bogdanp/dramatiq/blob/master/dramatiq/brokers/redis.py) and [dispatch.lua](https://github.com/Bogdanp/dramatiq/blob/master/dramatiq/brokers/redis/dispatch.lua).

Redis atomically moves queued delivery IDs into worker-owned acknowledgement sets using Lua. A transport ID is distinct from a logical Dramatiq message ID, because retries can reuse logical IDs. Settlement requires ownership in the acknowledgement set. Commands update worker heartbeats; maintenance requeues deliveries owned by dead workers and purges old dead letters. Consumer prefetch is bounded and DQ/eta messages integrate with the standard worker.

Adopted: separate delivery IDs, atomic batch claims, owner-fenced settlement, bounded outstanding work, delays, requeue, connection error handling and dead letters. Changed: SQL server time and per-claim ownership tokens replace heartbeat sets; every ownership epoch has a fresh token, even when redelivered to the same consumer. Expired claims are eligible in the next fetch, eliminating a separate crash reaper. Heartbeats update up to 500 claim tokens per query. Idle polls use bounded jittered backoff rather than fixed sleeps.

## RabbitMQ

Reviewed [RabbitmqBroker](https://github.com/Bogdanp/dramatiq/blob/master/dramatiq/brokers/rabbitmq.py): consumer acknowledgements, prefetch, connection-scoped delivery tags, persistent messages and optional publisher confirms. SQL transaction commit substitutes for publication confirmation. Explicit caller-owned connections allow the job insert and the business write to commit atomically. The per-claim token serves the role of a scoped delivery tag. This library does not implement RabbitMQ exchanges, routing or distributed broker clustering.

## PostgreSQL

Reviewed [dramatiq-postgres](https://github.com/danielgatis/dramatiq-postgres), particularly `dramatiq_postgres/broker.py`: SQL atomic claims, heartbeat recovery, polling safety net, optional LISTEN/NOTIFY, and consumer integration. The reviewed commit is recorded in VALIDATION.md. SQL Server has no directly equivalent assumed here for PostgreSQL LISTEN/NOTIFY or FOR UPDATE SKIP LOCKED. Transactional enqueue accepts the business connection explicitly. Result storage uses Dramatiq's standard serialization and failure envelopes.

## SQL Server concurrency

[Table hints](https://learn.microsoft.com/en-us/sql/t-sql/queries/hints-transact-sql-table) documents READPAST queue use and RCSI restrictions. READCOMMITTEDLOCK makes READPAST valid under RCSI; UPDLOCK reserves candidates until the short UPDATE transaction commits. READCOMMITTEDLOCK and ROWLOCK share a granularity hint group and must not be combined. READPAST skips row locks, not page locks. Readers can still block under page locks, schema locks, and lock escalation.

[UPDATE / OUTPUT](https://learn.microsoft.com/en-us/sql/t-sql/queries/update-transact-sql) atomically claims rows and returns payload and ownership data. OUTPUT row order is not guaranteed; the consumer explicitly sorts the batch by priority, availability and identity position. Indexes cover queue eligibility and lease-token lookup. Delays use SQL server time, so far-future jobs do not occupy worker slots. Lease renewal uses millisecond precision and never revives an already-expired epoch.

[Locking and row versioning](https://learn.microsoft.com/en-us/sql/relational-databases/sql-server-transaction-locking-and-row-versioning-guide) explains isolation and escalation. Worker operational connections use READ COMMITTED; no SQL transaction spans an actor's external work. Forked processes discard inherited pool references before SQL access. DDL is explicit and serialized via transaction-owned application locks. Runtime principals need no schema-altering privileges.

## Polling versus native Service Broker

[Service Broker](https://learn.microsoft.com/en-us/sql/database-engine/configure-windows/sql-server-service-broker) provides durable transactional messaging. [WAITFOR RECEIVE](https://learn.microsoft.com/en-us/sql/t-sql/statements/receive-transact-sql) blocks until messages arrive, avoiding empty-table polling. It locks a conversation group until its transaction finishes. It does not have ordinary AMQP-style acknowledgement of a committed RECEIVE after arbitrary long-running external work.

[Azure feature comparison](https://learn.microsoft.com/en-us/azure/azure-sql/database/features-comparison) lists Service Broker as unavailable on Azure SQL Database and available on Managed Instance. It also requires conversation/endpoint lifecycle and poison-message handling. A separate Service Broker transport could atomically RECEIVE into an execution table, commit, then execute under a lease. That would remove table polling for incoming work but still require execution recovery and delay scheduling. This release does not pretend that a WAITFOR DELAY loop or a non-durable notification is an equivalent substitute.

Table polling is a deliberate compatibility/performance tradeoff. Batch claims reduce active workload round trips; jittered adaptive backoff bounds idle load. Service Broker is a candidate for a separately tested transport, not a hidden requirement or an unverified mode flag in this release.

## Failure contracts

A failed enqueue may have committed; it is not blindly retried. Successful claim plus process death recovers after lease expiry. Settlement after loss of ownership is a no-op. Consumer shutdown releases cached claims but does not prematurely release already-yielded actors that may still execute. Failure to renew can overlap actors on different workers: application idempotency is mandatory. Hung actors with healthy heartbeat threads require execution time limits and supervision.

CLI health reports SQL reachability and backlog conditions. It does not equate an empty queue with a living worker. Synthetic actor probes and container/process supervision complement it. Detailed DBAPI chains are suppressed in broker/CLI output because they may contain parameters; safe SQLSTATEs are preserved where available.

## Boundaries

COE-CORE migration is separate. Its domain cancellation, file-generation fencing, progress streams and indexing dependencies remain application responsibilities. The transport is not a workflow engine or an audit history store. Redis may still be needed for non-queue features. No native Service Broker mode, broker clustering, message fanout, or exactly-once external operations are claimed.
