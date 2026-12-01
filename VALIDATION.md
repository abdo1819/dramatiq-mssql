# Validation record — 0.2.0rc1

Reviewed PostgreSQL reference commit: `1f1e61cf4e480919b73f9d1b79697593199b672f`. Redis/RabbitMQ behavior was reviewed against installed Dramatiq 2.0.0 and the upstream sources linked in DESIGN.md.

Local integration tests used a dedicated SQL Server database. Each test provisions/drops unique queue/result tables. No COE domain tables were changed. URLs and credentials are not stored in this repository.

| Python | Dramatiq | SQLAlchemy / pyodbc | RCSI | Outcome |
|---|---|---|---|---|
| 3.13.2 | 2.0.0 | 2.0.45 / 5.3.0 | ON | 32 passed |
| 3.13.2 | 1.18.0 | 2.1.9 / 5.5.0 | OFF | 32 passed |
| 3.13.2 | 2.2.0 | 2.1.9 / 5.5.0 | ON | 32 passed |
| 3.13.2 | 2.2.0, installed wheel | 2.1.9 / 5.5.0 | OFF | 32 passed |

GitHub's defined Python 3.10/3.12/3.13 and SQL Server 2022/2025 matrix has not yet been executed on a remote repository. Azure SQL Database/Managed Instance have not been exercised against live cloud accounts. Compatibility targets must not be presented as completed certification.

Tests cover concurrent batch claims; locked-head skipping; commit/rollback; stale epochs including redelivery to the same consumer; process-kill recovery; lease renewal beyond lease duration; native delayed availability; prefetch; cached-claim release; malformed-message dead-lettering; retry/delay through actual workers; real result middleware; concurrent result upserts; expired results; killed SQL connection recovery; forked producers; legacy schema upgrade; serialized provisioning; queue-name case sensitivity; injected operational failure; metrics and CLI exit codes.

Local no-op benchmark smoke run: 500 jobs, 4 threads, 256-byte payload, Python 3.13.2 / Dramatiq 2.0.0. Observed 241.34 enqueues/s, 240.53 completions/s; enqueue-to-actor p50 9.451 ms, p95 13.832 ms, p99 25.699 ms. This was a single development-machine run with uncontrolled background load, not a capacity claim or a comparison with Redis/RabbitMQ. The reproducible harness is in benchmarks/.

Wheel and source distribution build and `twine check` passed. Ruff lint and formatting checks passed. The built wheel was installed into a separate target directory and passed the full 32-test suite; the runner asserted that imports resolved to the installed wheel, not the source tree.

No package has been uploaded to PyPI and no production application has been migrated. To graduate from release candidate to stable, execute the hosted compatibility matrix and sustained-load/resource-impact measurements on representative deployment hardware. Additional failover, network partition and disk-pressure testing are recommended for deployment-specific resilience requirements.
