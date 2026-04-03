#!/usr/bin/env python3
"""Asyncio ping benchmark for fdb-gateway.

Each worker task loops for --duration seconds, sending Ping RPCs as fast as
possible.  Reports round-trip latency stats and throughput at the end.

Usage:
    python ping_benchmark.py
    python ping_benchmark.py --workers 20 --duration 30
    python ping_benchmark.py --address myhost:50051 --workers 50
"""

import argparse
import asyncio
import statistics
import time

from fdb_gateway import AsyncFdbGatewayClient
from tqdm import tqdm


async def worker(
    client: AsyncFdbGatewayClient,
    duration_secs: float,
    out: dict,
    progress: tqdm,
) -> None:
    deadline = time.monotonic() + duration_secs
    while time.monotonic() < deadline:
        try:
            latency = await client.ping()
            out["latencies"].append(latency)
            out["ops"] += 1
            progress.update(1)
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
    parser = argparse.ArgumentParser(description="fdb-gateway asyncio ping benchmark")
    parser.add_argument(
        "--address",
        default="localhost:50051",
        help="Gateway gRPC address (default: localhost:50051)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=10,
        help="Number of concurrent worker tasks (default: 10)",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=30.0,
        help="Benchmark duration in seconds (default: 30)",
    )
    args = parser.parse_args()

    results = [{"ops": 0, "latencies": [], "errors": 0} for _ in range(args.workers)]

    print(f"Starting ping benchmark: {args.workers} workers × {args.duration}s")
    print(f"Gateway: {args.address}\n")

    async with AsyncFdbGatewayClient(args.address) as client:
        t_start = time.monotonic()
        with tqdm(
            total=None, unit="ping", unit_scale=True, dynamic_ncols=True, desc="pings"
        ) as progress:
            await asyncio.gather(
                *[worker(client, args.duration, results[i], progress) for i in range(args.workers)]
            )
        elapsed = time.monotonic() - t_start

    total_ops = sum(r["ops"] for r in results)
    total_errors = sum(r["errors"] for r in results)
    all_latencies = [lat for r in results for lat in r["latencies"]]

    throughput = total_ops / elapsed if elapsed > 0 else 0.0

    print(f"{'Workers:':<16} {args.workers}")
    print(f"{'Duration:':<16} {elapsed:.1f} s")
    print()
    print(f"{'Total pings:':<16} {total_ops:,}")
    print(f"{'Throughput:':<16} {throughput:,.0f} pings/s")

    if all_latencies:
        ms = [lat * 1000 for lat in all_latencies]
        print()
        print("RTT latency (ms):")
        print(f"  {'mean':<8} {'p50':<8} {'p95':<8} {'p99':<8} {'max':<8}")
        print(
            f"  {statistics.mean(ms):<8.3f} "
            f"{percentile(ms, 50):<8.3f} "
            f"{percentile(ms, 95):<8.3f} "
            f"{percentile(ms, 99):<8.3f} "
            f"{max(ms):<8.3f}"
        )

    print()
    print(f"Errors: {total_errors}")


if __name__ == "__main__":
    asyncio.run(main())
