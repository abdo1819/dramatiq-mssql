# Durable broker comparison and SQL deployment failures

Measured on 2026-12-01 against published **dramatiq-mssql 0.2.0rc1**, Dramatiq 2.2.0, SQL Server 2022 (16.0.4250.1), Redis 7.4.5 and RabbitMQ 4.4.1. [Per-trial metrics and generated tables](results/SUMMARY.md), [method and reproduction](README.md), [host facts](results/host.json), and [actual durability settings](results/durability.json) accompany this report.

## Findings

The SQL transport delivered all submitted jobs and recovered all committed jobs in the tested faults. It was substantially slower than the dedicated brokers and required more SQL CPU/log traffic. It should not be promoted as a speed-equivalent Redis/RabbitMQ replacement. Its reason to exist is atomic publication with business data and fewer separately operated services, subject to the application's measured capacity and latency requirements.

Small-payload burst results below use four producer threads and 1,000 no-op jobs per trial. Values are medians of three repetitions; p95/p99 are medians of per-trial percentiles. Burst latency includes backlog and is not a standalone network round-trip measurement.

| Worker threads | Broker | Actor completions/s | Enqueue-to-actor p95 ms | p99 ms |
|---:|---|---:|---:|---:|
| 4 | SQL | 145.4 | 4,915.08 | 5,096.15 |
| 4 | Redis | 842.4 | 324.20 | 330.93 |
| 4 | RabbitMQ | 1,387.8 | 137.25 | 139.04 |
| 16 | SQL | 246.8 | 69.90 | 88.35 |
| 16 | Redis | 1,073.5 | 9.97 | 21.32 |
| 16 | RabbitMQ | 1,428.8 | 76.86 | 79.70 |

Higher concurrency changes both consumption and the rate at which producers can submit while competing for SQL resources. The different burst latencies therefore must not be interpreted as pure per-message transport costs. SQL's 16-thread trials used about 199% of one CPU core, close to the container's two-core quota. The larger 4 KiB payload profile also appears in the generated table and preserves the throughput gap.

## Idle load and SQL impact

With one normal and one delay consumer, the SQL broker executed 38 instrumented queue statements in 15 seconds: about **2.53/s**, including warm backoff. It wrote no SQL log bytes during that idle trial. SQL container CPU averaged 3.26% of one core; Redis and RabbitMQ service CPU were 0.41% and 0.37%. These are short local samples, not universal idle resource budgets. Driver-level isolation/reset statements are outside the execute-event counter.

The 30-second, 100-submissions/s runs delivered 3,000 unique jobs each:

| Broker | Actor completions/s | p95 ms | p99 ms | SQL probe p95 ms | SQL CPU, % of one core | SQL physical log MiB |
|---|---:|---:|---:|---:|---:|---:|
| SQL | 99.83 | 1,296.90 | 1,596.80 | 3.58 | 67.60 | 28.48 |
| Redis | 100.02 | 12.82 | 18.27 | 2.45 | 2.93 | 0.01 |
| RabbitMQ | 100.03 | 2.03 | 3.56 | 3.41 | 3.95 | 0.00 |

The SQL read probe is a single indexed lookup at approximately ten reads/s on the same database. It did not establish a business-query p95 regression at this load: the SQL idle probe p95 was 4.17 ms. This does **not** prove that real application queries are unaffected. High burst SQL CPU and roughly 9–20 MiB of log writes per 1,000 jobs remain meaningful shared-database costs. Small log deltas during other-broker runs are background database activity, not those brokers writing job rows to SQL.

Container CPU is service CPU only; the benchmark client/worker Python process runs on the host and is not included in those CPU counters. The Docker host did not expose block I/O counters, so those fields are explicitly null. SQL log bytes were measured separately through `sys.dm_io_virtual_file_stats`; they are not a complete measure of all disk writes.

## Extended SQL soak

The additional **120-second** run used 16 worker threads and a target of 100 submissions/s. All **12,000 jobs executed once**, with 99.99 actor completions/s. Queue latency was p50 27.149 ms, p95 65.775 ms and p99 1,302.728 ms. SQL probe p95 was 4.338 ms; SQL CPU averaged 78.721% of one core and physical log writes were about 122.85 MiB.

This shows a tail-latency limitation even when the average submission rate is sustained. It is a two-minute soak, not an hours-long endurance, failover or production-SLO certification. [Full soak metrics](results/sql_soak.json) record the resource window and queue-drain confirmation separately.

## Real deployment failures

The restart and TCP-cutoff tests hold actors at a gate until fault injection, so already-completed jobs cannot trivially satisfy the test. A local TCP proxy closes existing sockets and rejects new connections; it does not merely simulate an exception in Python.

| Scenario | Unique effects / expected | Executions | Observed recovery |
|---|---:|---:|---|
| SQL container restart during work | 100 / 100 | 100 | 6.378 s restart/unavailability interval; drain 1.079 s after readiness |
| TCP cutoff during work | 100 / 100 | 108 | 8.002 s cutoff; drain 3.087 s after restoration |
| 8-second jobs with 6-second lease, 1-second heartbeat | 12 / 12 | 12 | Completed in 24.118 s without lease-driven duplicate execution |
| Eight producer threads, four worker threads | 400 / 400 | 400 | Completed in 4.274 s |

The TCP cutoff caused **eight duplicate executions**, while every expected business ID was present. This is a direct demonstration of at-least-once execution. The effect model uses an in-memory set keyed by business ID to model idempotent effects; it does not make external APIs exactly-once. Enqueue during the complete cutoff raised `ConnectionClosed` and was not automatically retried. [Failure metrics](results/failures.json) preserve counts and durations.

## Durability and experimental boundaries

All brokers had persistent local volumes and a two-CPU quota. SQL used FULL recovery with delayed durability disabled; Redis used AOF with fsync always and no eviction; RabbitMQ used persistent messages, durable classic queues and publisher confirms. These profiles target acknowledged single-node local persistence. There was no replication, quorum topology, WAN, physical host crash or power-loss test. Images/digests, memory limits, host CPU and versions are recorded in JSON.

The test host was a WSL2 development machine with other development services left running. Brokers ran sequentially and ordering rotated between repetitions. Resource measurements span confirmed drain; throughput stops at the later of acknowledged producer submission and final actor completion, avoiding each transport's different `join()` observation delay. One worker warmup job is executed; burst producer threads may still establish connections/channels inside timing. Empty RabbitMQ queue definitions remain until disposable-container teardown, so memory includes that metadata.

These are transport comparisons. Redis/RabbitMQ trials do not include SQL outbox publication or business-domain updates. A complete atomic business-write comparison would need to add that work. Per-trial JSON preserves the reported quantiles and resource counters; individual per-message latency samples were not retained. The scripts expose the exact percentile calculation and the report's aggregation is unit tested.

## Recommendation and next work

Use Redis/RabbitMQ for the low-latency/high-rate requirements represented by this test. Consider this SQL transport when atomic enqueue and operational simplicity matter enough to accept measured database cost and queue latency, with database headroom established against a representative application workload.

Before a stable release, profile the latency tail and per-delivery transaction cost. Candidate areas include consumer waiting while prefetch is full, acknowledgement round trips, and pool/isolation setup; this experiment does not isolate their individual contributions. Service Broker changes idle wakeup behavior, while transaction and acknowledgement costs still require measurement. Do not mask the measured tail by reporting only the best concurrency/payload result.

Repeat on deployment hardware with real queries/jobs, longer soaks, multiple worker processes/hosts, network partitions during commit, replica failover and disk-pressure scenarios. No production services were restarted, and this documentation update does not republish the package or migrate COE-CORE.
