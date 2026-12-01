# Reproducible transport benchmarks

Run on disposable brokers with matching machine/network placement. Install local package first. For other transports install `dramatiq[redis,rabbitmq]`. Set MSSQL_BROKER_URL / REDIS_BROKER_URL / RABBITMQ_BROKER_URL; URLs never appear in output.

```bash
python benchmarks/throughput.py --broker mssql --messages 1000 --threads 4
python benchmarks/throughput.py --broker redis --messages 1000 --threads 4
python benchmarks/throughput.py --broker rabbitmq --messages 1000 --threads 4
```

Each run isolates its queue, executes real Dramatiq actors, and reports enqueue/completion rates and enqueue-to-actor p50/p95/p99 latency. Test multiple payload sizes, worker counts, and sustained loads. Repeat and report distributions; do not select the best run. Startup, schema creation and teardown are outside the timing. Initial worker readiness is part of pickup latency. The no-op actor intentionally measures transport overhead, not an LLM workload.

RabbitMQ publisher confirms are enabled. Redis durability is controlled by its server configuration; document AOF/replication/fsync settings before comparisons. A SQL transactional enqueue is not equivalent to a non-durable Redis enqueue. This script compares transports, not COE's complete SQL-outbox-plus-Redis pipeline. It creates no outbox for Redis or RabbitMQ.

Capture SQL CPU, log bytes written/flushed, lock waits, storage latency and normal application-query p95 alongside the script's output. Throughput without impact on business queries is insufficient evidence for sharing an OLTP database. The harness does not automatically grant or assume DMV access. RabbitMQ test queue definitions remain after flushing: use a disposable vhost or clean them administratively.
