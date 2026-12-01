# Measured validation results

Generated from committed raw JSON. Rates include acknowledged producer submission and actor completion. Queue-drain confirmation is outside rate timing to exclude transport-specific join() polling delay; warmup and shutdown are excluded.

Burst columns report medians across repetitions (N shown). The bracketed range is minimum–maximum completion rate. Latency percentiles are medians of per-run percentiles, not percentiles pooled across runs.

| Payload bytes | Worker threads | Broker | N | Jobs/s [range] | p95 ms | p99 ms | SQL CPU, % of one core | SQL log MiB |
|---:|---:|---|---:|---:|---:|---:|---:|---:|
| 256 | 4 | rabbitmq | 3 | 1387.8 [1267.0–1396.8] | 137.25 | 139.04 | 2.54 | 0.00 |
| 256 | 4 | redis | 3 | 842.4 [840.8–888.5] | 324.20 | 330.93 | 2.09 | 0.00 |
| 256 | 4 | sql | 3 | 145.4 [127.0–145.6] | 4915.08 | 5096.15 | 65.10 | 10.94 |
| 256 | 16 | rabbitmq | 3 | 1428.8 [1404.0–1517.8] | 76.86 | 79.70 | 2.68 | 0.01 |
| 256 | 16 | redis | 3 | 1073.5 [1035.6–1080.5] | 9.97 | 21.32 | 2.47 | 0.00 |
| 256 | 16 | sql | 3 | 246.8 [241.4–250.9] | 69.90 | 88.35 | 199.02 | 10.67 |
| 4096 | 4 | rabbitmq | 3 | 1373.4 [1357.4–1472.4] | 181.31 | 187.97 | 2.17 | 0.00 |
| 4096 | 4 | redis | 3 | 852.1 [784.5–865.4] | 300.04 | 316.54 | 2.12 | 0.00 |
| 4096 | 4 | sql | 3 | 141.4 [123.4–168.3] | 4867.80 | 5053.72 | 72.25 | 19.70 |
| 4096 | 16 | rabbitmq | 3 | 1452.2 [1334.7–1478.1] | 173.26 | 181.73 | 2.19 | 0.00 |
| 4096 | 16 | redis | 3 | 1035.3 [1020.9–1040.1] | 9.34 | 15.51 | 2.27 | 0.00 |
| 4096 | 16 | sql | 3 | 243.0 [222.8–251.5] | 73.64 | 96.98 | 198.76 | 18.56 |

## Idle (15 seconds per broker)

| Broker | Instrumented SQL queue statements/s | Broker CPU, % of one core | SQL probe p95 ms |
|---|---:|---:|---:|
| sql | 2.53 | 3.26 | 4.17 |
| redis | 0.00 | 0.41 | 3.57 |
| rabbitmq | 0.00 | 0.37 | 4.74 |

## Sustained (100 submissions/s, 30 seconds)

| Broker | Jobs delivered | Executions | Achieved jobs/s | p95 ms | p99 ms | SQL probe p95 ms | SQL CPU, % of one core | SQL log MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| sql | 3000 | 3000 | 99.83 | 1296.90 | 1596.80 | 3.58 | 67.60 | 28.48 |
| redis | 3000 | 3000 | 100.02 | 12.82 | 18.27 | 2.45 | 2.93 | 0.01 |
| rabbitmq | 3000 | 3000 | 100.03 | 2.03 | 3.56 | 3.41 | 3.95 | 0.00 |

## SQL deployment failures and execution

| Scenario | Result | Expected / unique effects | Executions | Duplicate executions | Outage s | Drain after restore s |
|---|---|---:|---:|---:|---:|---:|
| database_restart | passed | 100 / 100 | 100 | 0 | 6.378 | 1.079 |
| tcp_interruption | passed | 100 / 100 | 108 | 8 | 8.002 | 3.087 |
| long_running | passed | 12 / 12 | 12 | 0 | — | — |
| concurrent_producers | passed | 400 / 400 | 400 | 0 | — | — |

## Extended SQL soak

| Duration s | Threads | Target jobs/s | Unique jobs | Executions | Achieved jobs/s | p95 ms | p99 ms | SQL probe p95 ms |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 120 | 16 | 100 | 12000 | 12000 | 99.99 | 65.78 | 1302.73 | 4.34 |
