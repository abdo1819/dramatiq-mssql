# Reproduce performance and deployment validation

These are opt-in tests using **dedicated disposable containers**. They never restart COE's services. They require Linux/Docker, Docker socket access, Microsoft ODBC Driver 18, about 5 GiB free RAM and available loopback ports 21433, 26379, 25672 and 25673. Fault tests explicitly restart only `dramatiq-validation-sql` and cut a test-local TCP proxy. Do not point them at production services.

```bash
python -m pip install -e '.[test,benchmark]' requests
docker compose -p dramatiq-validation -f validation/compose.yml up -d
python validation/performance.py --output validation/results/performance.json
python validation/settings.py
python validation/failures.py --output validation/results/failures.json
python validation/soak.py --seconds 120 --rate 100 --threads 16 --output validation/results/sql_soak.json
python validation/summarize.py --performance validation/results/performance.json --failures validation/results/failures.json --soak validation/results/sql_soak.json --output validation/results/SUMMARY.md
# Stop/remove test services, retaining persistent data volumes:
docker compose -p dramatiq-validation -f validation/compose.yml down
```

Use `--repeats`, `--jobs`, and `--sustained-seconds` to change the performance matrix. Capture new results separately instead of presenting modified runs as the committed baseline. An additional two-minute SQL-only soak uses 16 worker threads at a target of 100 jobs/s. The committed run tests the published 0.2.0rc1 package, Dramatiq 2.2.0 and the settings/images recorded alongside results. Workload: 36 burst trials (3 brokers × 2 payloads × 2 worker-thread counts × 3 repeats), three idle trials, and three sustained trials. Each burst submits 1,000 jobs from four producer threads. Each sustained trial targets 100 jobs/s for 30 seconds with four worker threads. Worker startup, queue creation and shutdown are excluded from timing. One warmup actor is executed. Burst producer threads can still establish their own connections/channels inside timing; these short trials are not warmed-producer maximum-throughput claims. SQL Server, Redis and RabbitMQ run on one Docker host; no WAN or HA topology is simulated.

## Durability comparison

SQL Server uses FULL recovery with delayed durability disabled. Redis uses AOF `appendfsync always`, no RDB snapshots and no eviction. RabbitMQ uses durable classic queues, persistent messages and publisher confirms through the stock Dramatiq broker. Data lives on Docker volumes on the same host. Each service has a two-CPU quota; SQL Server has a 3 GiB container memory limit and 2 GiB SQL memory setting, other brokers 1 GiB container limits. Actual image digests and versions are recorded. This aims at acknowledged **single-node local persistence**, not replicated quorum/HA equivalence. Storage-controller and host-power-loss behavior are not tested.

Redis every-second persistence is intentionally not used because its acknowledged-loss window differs. [Redis persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/) and [RabbitMQ confirms](https://www.rabbitmq.com/docs/confirms) describe these distinctions. No SQL outbox is added to Redis/RabbitMQ in this transport comparison. A transactional business-write-plus-publication comparison would need to include that extra work and is a different experiment.

## Measurements and limits

- Completion throughput ends at the later of acknowledged producer submission and last actor completion. Queue-drain confirmation happens afterward; its duration is recorded separately so transport-specific join() polling intervals do not distort rates. Resource counters span the full interval through confirmed drain. p95/p99 measure producer send invocation to actor start. They include queue backlog under burst load. They are not isolated single-message network latency.
- Each group has three trials. SUMMARY reports median throughput, min/max throughput and median of the per-trial latency percentiles. It does not combine quantiles incorrectly into a pooled percentile.
- Idle load is measured over 15 seconds after one warmup job, with default one-second worker timeout so adaptive polling is not artificially capped. SQL statement counts are broker SQLAlchemy execute events; driver isolation/reset SQL is not counted, so they are not total server round trips.
- A read-only indexed SQL probe runs approximately 10 times/s against the same database for every transport, including Redis/RabbitMQ runs. It measures a simple round trip, not a representative business-query workload. Very short burst trials have few probe samples; the 30-second sustained trials give a more useful comparison.
- SQL physical log bytes come from `sys.dm_io_virtual_file_stats`, measured outside setup/teardown. Container CPU comes from cumulative Docker CPU nanoseconds; 100% means one core, and a two-core quota allows 200%. End memory is container usage including caches. Docker block I/O is `null` when the host does not expose those counters, rather than an invented zero.
- Background development services remain running. Broker execution is sequential, and broker ordering rotates between repetitions. These results are a reproducible local baseline, not a production SLO or a universal broker ranking.
- A 30-second sustained trial is a short soak, not an hours-long endurance certification. Use a longer duration and realistic external jobs to establish deployment capacity. Replicated failover, disk-full behavior and physical host power loss are outside this run.

## Failure scenarios

`failures.py` drives real standard Dramatiq Workers and checks every expected business ID, not just task counts. The effect model stores an in-memory set keyed by business ID so duplicate executions are visible separately from unique effects; this models idempotent application behavior and does not claim exactly-once external calls.

1. Hold actors at an execution gate, then restart SQL Server and release those actors while the restart is in progress, using a one-second Docker shutdown grace period. Recover connections, reclaim abandoned work and drain all committed jobs.
2. Close all existing TCP connections and reject new ones through a local proxy. Assert that enqueue fails during the cutoff, restore connectivity, then drain jobs committed before the fault. An enqueue error is not automatically retried because its commit may be ambiguous in general.
3. Run 8-second actors with a 6-second lease and 1-second heartbeat. Confirm ownership survives beyond the initial lease without duplicated execution.
4. Enqueue 400 jobs from eight concurrent producer threads and drain through four worker threads.

Recovery times depend on lease duration and Dramatiq's reconnect backoff, not only the database restart duration. Per-trial JSON metrics record execution counts, duplicate executions, outage duration and time to drain after restoration. A failed scenario is recorded before the script exits; investigate it instead of deleting it from the report.
