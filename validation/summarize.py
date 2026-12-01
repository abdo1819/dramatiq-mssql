"""Generate inspectable Markdown tables from measured JSON; no invented values."""

import argparse
from collections import defaultdict
import json
from pathlib import Path
from statistics import median


def generate(performance, failures=None, soak=None):
    rows = performance["runs"]
    bursts = defaultdict(list)
    for row in rows:
        if row["mode"] == "burst":
            assert row["unique_jobs"] == row["jobs"]
            bursts[(row["payload_bytes"], row["threads"], row["broker"])].append(row)
    lines = [
        "# Measured validation results",
        "",
        "Generated from committed raw JSON. Rates include acknowledged producer submission and actor completion. Queue-drain confirmation is outside rate timing to exclude transport-specific join() polling delay; warmup and shutdown are excluded.",
        "",
        "Burst columns report medians across repetitions (N shown). The bracketed range is minimum–maximum completion rate. Latency percentiles are medians of per-run percentiles, not percentiles pooled across runs.",
        "",
        "| Payload bytes | Worker threads | Broker | N | Jobs/s [range] | p95 ms | p99 ms | SQL CPU, % of one core | SQL log MiB |",
        "|---:|---:|---|---:|---:|---:|---:|---:|---:|",
    ]
    for (size, threads, kind), group in sorted(bursts.items()):
        rates = [r["completions_per_second"] for r in group]
        lines.append(
            f"| {size} | {threads} | {kind} | {len(group)} | {median(rates):.1f} [{min(rates):.1f}–{max(rates):.1f}] | {median(r['latency_ms']['0.95'] for r in group):.2f} | {median(r['latency_ms']['0.99'] for r in group):.2f} | {median(r['sql_resources']['cpu_core_percent'] for r in group):.2f} | {median(r['sql_log_bytes_written'] / 2**20 for r in group):.2f} |"
        )
    lines += [
        "",
        "## Idle (15 seconds per broker)",
        "",
        "| Broker | Instrumented SQL queue statements/s | Broker CPU, % of one core | SQL probe p95 ms |",
        "|---|---:|---:|---:|",
    ]
    for r in rows:
        if r["mode"] == "idle":
            lines.append(
                f"| {r['broker']} | {r['sql_broker_statements'] / r['seconds']:.2f} | {r['broker_resources']['cpu_core_percent']:.2f} | {r['sql_probe_ms']['0.95']:.2f} |"
            )
    lines += [
        "",
        "## Sustained (100 submissions/s, 30 seconds)",
        "",
        "| Broker | Jobs delivered | Executions | Achieved jobs/s | p95 ms | p99 ms | SQL probe p95 ms | SQL CPU, % of one core | SQL log MiB |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for r in rows:
        if r["mode"] == "sustained":
            assert r["unique_jobs"] == r["jobs"]
            lines.append(
                f"| {r['broker']} | {r['unique_jobs']} | {r['executions']} | {r['completions_per_second']:.2f} | {r['latency_ms']['0.95']:.2f} | {r['latency_ms']['0.99']:.2f} | {r['sql_probe_ms']['0.95']:.2f} | {r['sql_resources']['cpu_core_percent']:.2f} | {r['sql_log_bytes_written'] / 2**20:.2f} |"
            )
    if failures:
        lines += [
            "",
            "## SQL deployment failures and execution",
            "",
            "| Scenario | Result | Expected / unique effects | Executions | Duplicate executions | Outage s | Drain after restore s |",
            "|---|---|---:|---:|---:|---:|---:|",
        ]
        for r in failures:
            lines.append(
                f"| {r['scenario']} | {r['outcome']} | {r.get('expected_jobs')} / {r.get('unique_effects')} | {r.get('executions')} | {r.get('duplicate_executions')} | {r.get('outage_seconds') if r.get('outage_seconds') is not None else '—'} | {r.get('drain_after_restore_seconds') if r.get('drain_after_restore_seconds') is not None else '—'} |"
            )
    if soak:
        lines += [
            "",
            "## Extended SQL soak",
            "",
            "| Duration s | Threads | Target jobs/s | Unique jobs | Executions | Achieved jobs/s | p95 ms | p99 ms | SQL probe p95 ms |",
            "|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
            f"| {soak['requested_duration_seconds']} | {soak['threads']} | {soak['target_rate_per_second']} | {soak['unique_jobs']} | {soak['executions']} | {soak['completions_per_second']:.2f} | {soak['latency_ms']['0.95']:.2f} | {soak['latency_ms']['0.99']:.2f} | {soak['sql_probe_ms']['0.95']:.2f} |",
        ]
    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--performance", required=True)
    parser.add_argument("--failures")
    parser.add_argument("--output", required=True)
    parser.add_argument("--soak")
    args = parser.parse_args()
    performance = json.loads(Path(args.performance).read_text())
    failures = json.loads(Path(args.failures).read_text()) if args.failures else None
    soak = json.loads(Path(args.soak).read_text()) if args.soak else None
    Path(args.output).write_text(generate(performance, failures, soak))


if __name__ == "__main__":
    main()
