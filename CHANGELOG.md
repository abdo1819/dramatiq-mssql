# Changes

## Unreleased

- Reproducible durable SQL/Redis/RabbitMQ comparison, SQL impact probes, and deployment-failure harnesses with raw results.
- Recorded prerelease publication and hosted compatibility CI evidence.

## 0.2.0rc1

- Batch claims and lease renewal; fresh ownership tokens on every claim.
- Database-side delay availability, priority-aware claiming and adaptive jittered polling.
- SQL results backend with expiry and bounded cleanup.
- Administrative initialization, metrics, health and maintenance commands.
- Serialized idempotent provisioning and upgrade from the initial table schema.
- Fork-safe pool disposal, bounded queries, payload validation and malformed-message quarantine.
- Concurrent, crash, connection recovery, transaction, retry, delay and real-worker tests.
- Packaging, CI compatibility matrix, manual test-gated publishing and reproducible benchmarks.

## 0.1.0

Initial table-backed transport and functional SQL Server tests.
