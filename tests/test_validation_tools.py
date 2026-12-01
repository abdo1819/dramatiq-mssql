"""Check that report generation preserves measurement meanings."""

import importlib.util
from pathlib import Path

import pytest

spec = importlib.util.spec_from_file_location(
    "validation_summary", Path(__file__).resolve().parents[1] / "validation/summarize.py"
)
summary = importlib.util.module_from_spec(spec)
spec.loader.exec_module(summary)


def row(rate, p95, p99):
    return dict(
        mode="burst",
        broker="sql",
        payload_bytes=256,
        threads=4,
        jobs=1000,
        unique_jobs=1000,
        completions_per_second=rate,
        latency_ms={"0.95": p95, "0.99": p99},
        sql_resources={"cpu_core_percent": 20},
        sql_log_bytes_written=1048576,
    )


def test_summary_reports_median_and_range_without_pooling_quantiles():
    rendered = summary.generate({"runs": [row(100, 10, 20), row(300, 30, 40), row(200, 50, 60)]})
    assert "| sql | 3 | 200.0 [100.0–300.0] | 30.00 | 40.00 |" in rendered
    assert "not percentiles pooled across runs" in rendered


def test_summary_rejects_missing_jobs():
    sample = row(100, 10, 20)
    sample["unique_jobs"] = 999
    with pytest.raises(AssertionError):
        summary.generate({"runs": [sample]})
