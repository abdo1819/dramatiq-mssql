"""Longer SQL concurrency soak; run after comparison trials, not alongside them."""

import argparse
import json
from pathlib import Path

from common import prepare
from performance import run


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=int, default=120)
    parser.add_argument("--rate", type=int, default=100)
    parser.add_argument("--threads", type=int, default=16)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    if min(args.seconds, args.rate, args.threads) < 1:
        parser.error("All workload sizes must be positive")
    prepare()
    result = run(
        "sql",
        jobs=args.rate * args.seconds,
        threads=args.threads,
        payload_size=256,
        sustained_seconds=args.seconds,
        rate=args.rate,
    )
    assert result["unique_jobs"] == args.rate * args.seconds
    result["requested_duration_seconds"] = args.seconds
    Path(args.output).write_text(json.dumps(result, indent=2))
    print(json.dumps(result))


if __name__ == "__main__":
    main()
