#!/usr/bin/env python3
"""Asyncio write benchmark for fdb-gateway.

Each worker task loops for --duration seconds, writing batches of UUID keys
with 1 KB random values.  Reports throughput and transaction latency at the end.

Usage:
    python benchmark.py
    python benchmark.py --workers 50 --duration 60 --batch-size 20
    python benchmark.py --address myhost:50051 --workers 100
"""

import argparse
import asyncio
import os
import statistics
import time
import uuid

from fdb_gateway import AsyncFdbGatewayClient, Key, Value
from tqdm import tqdm


async def worker(
    client: AsyncFdbGatewayClient,
    duration_secs: float,
    batch_size: int,
    value_size: int,
    out: dict,
    progress: tqdm,
) -> None:
    deadline = time.monotonic() + duration_secs
    while time.monotonic() < deadline:
        entries = [
            (Key([str(uuid.uuid4())]), Value(os.urandom(value_size))) for _ in range(batch_size)
        ]
        t0 = time.perf_counter()
        try:
            async with await client.start_transaction() as tr:
                await tr.set(entries)
            out["latencies"].append(time.perf_counter() - t0)
            out["ops"] += batch_size
            progress.update(batch_size)
        except Exception:
            out["errors"] += 1


def percentile(data: list[float], p: float) -> float:
    if not data:
        return 0.0
    sorted_data = sorted(data)
    k = (len(sorted_data) - 1) * p / 100
    lo, hi = int(k), min(int(k) + 1, len(sorted_data) - 1)
    return sorted_data[lo] + (sorted_data[hi] - sorted_data[lo]) * (k - lo)


async def main() -> None:
    parser = argparse.ArgumentParser(description="fdb-gateway asyncio write benchmark")
    parser.add_argument(
        "--address",
        default="localhost:50051",
        help="Gateway gRPC address (default: localhost:50051)",
    )
    parser.add_argument(
        "--workers", type=int, default=10, help="Number of concurrent worker tasks (default: 10)"
    )
    parser.add_argument(
        "--duration", type=float, default=30.0, help="Benchmark duration in seconds (default: 30)"
    )
    parser.add_argument(
        "--batch-size", type=int, default=10, help="Key-value pairs per transaction (default: 10)"
    )
    parser.add_argument(
        "--value-size", type=int, default=1024, help="Value size in bytes (default: 1024)"
    )
    args = parser.parse_args()

    results = [{"ops": 0, "latencies": [], "errors": 0} for _ in range(args.workers)]

    print(
        f"Starting benchmark: {args.workers} workers × {args.duration}s"
        f" × batch={args.batch_size} × value={args.value_size}B"
    )
    print(f"Gateway: {args.address}\n")

    async with AsyncFdbGatewayClient(args.address) as client:
        t_start = time.monotonic()
        with tqdm(
            total=None, unit="write", unit_scale=True, dynamic_ncols=True, desc="writes"
        ) as progress:
            await asyncio.gather(
                *[
                    worker(
                        client,
                        args.duration,
                        args.batch_size,
                        args.value_size,
                        results[i],
                        progress,
                    )
                    for i in range(args.workers)
                ]
            )
        elapsed = time.monotonic() - t_start

    total_ops = sum(r["ops"] for r in results)
    total_errors = sum(r["errors"] for r in results)
    all_latencies = [lat for r in results for lat in r["latencies"]]
    txn_count = len(all_latencies)

    throughput = total_ops / elapsed if elapsed > 0 else 0.0
    txn_rate = txn_count / elapsed if elapsed > 0 else 0.0

    print(f"{'Workers:':<16} {args.workers}")
    print(f"{'Duration:':<16} {elapsed:.1f} s")
    print(f"{'Batch size:':<16} {args.batch_size}")
    print(f"{'Value size:':<16} {args.value_size} B")
    print()
    print(f"{'Total writes:':<16} {total_ops:,}")
    print(f"{'Throughput:':<16} {throughput:,.0f} writes/s")
    print(f"{'Transactions:':<16} {txn_count:,} ({txn_rate:,.0f} txn/s)")

    if all_latencies:
        ms = [lat * 1000 for lat in all_latencies]
        print()
        print("Txn latency (ms):")
        print(f"  {'mean':<8} {'p50':<8} {'p95':<8} {'p99':<8} {'max':<8}")
        print(
            f"  {statistics.mean(ms):<8.1f} "
            f"{percentile(ms, 50):<8.1f} "
            f"{percentile(ms, 95):<8.1f} "
            f"{percentile(ms, 99):<8.1f} "
            f"{max(ms):<8.1f}"
        )

    print()
    print(f"Errors: {total_errors}")


if __name__ == "__main__":
    asyncio.run(main())
