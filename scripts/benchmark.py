from __future__ import annotations

import argparse
import asyncio
import sys
import tempfile
import time
import uuid
from pathlib import Path
from typing import List, Tuple

import httpx

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from app.config import Settings  # noqa: E402
from app.main import create_app  # noqa: E402


def _percentile(sorted_vals: List[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int((pct / 100.0) * len(sorted_vals))))
    return sorted_vals[idx]


async def _run_benchmark_against_client(
    client: httpx.AsyncClient,
    rounds: int,
    concurrency: int,
) -> None:
    create_resp = await client.post(
        "/api/auctions",
        json={
            "title": "Benchmark Lot",
            "starting_price_cents": 10_000,
            "min_increment_cents": 500,
            "duration_seconds": 300,
            "anti_snipe_enabled": False,
        },
    )
    create_resp.raise_for_status()
    auction_id = create_resp.json()["id"]

    latencies_ms: List[float] = []
    accepted_total = 0
    rejected_total = 0
    error_total = 0

    async def _send_bid(bidder: str, amount_cents: int) -> Tuple[bool, float]:
        t0 = time.perf_counter()
        resp = await client.post(
            f"/api/auctions/{auction_id}/bids",
            json={
                "bidder_id": bidder,
                "amount_cents": amount_cents,
                "idempotency_key": str(uuid.uuid4()),
            },
        )
        dt_ms = (time.perf_counter() - t0) * 1000.0
        if resp.status_code != 200:
            raise RuntimeError(f"Unexpected status {resp.status_code}")
        return bool(resp.json()["accepted"]), dt_ms

    wall_start = time.perf_counter()
    for round_idx in range(rounds):
        target_amount = 10_000 + (round_idx * 500)
        tasks = [
            _send_bid(f"bench-user-{round_idx}-{i}", target_amount)
            for i in range(concurrency)
        ]
        outcomes = await asyncio.gather(*tasks, return_exceptions=True)
        round_accepted = 0
        for item in outcomes:
            if isinstance(item, Exception):
                error_total += 1
            else:
                ok, ms = item
                latencies_ms.append(ms)
                if ok:
                    round_accepted += 1
                    accepted_total += 1
                else:
                    rejected_total += 1
        assert round_accepted == 1, f"Expected 1 winner in round {round_idx}, got {round_accepted}"

    elapsed = time.perf_counter() - wall_start
    total_reqs = rounds * concurrency
    sorted_lat = sorted(latencies_ms)

    print("=== PulseBid Concurrency Benchmark ===")
    print(f"Rounds:           {rounds}")
    print(f"Concurrency/rnd:  {concurrency}")
    print(f"Total requests:   {total_reqs}")
    print(f"Accepted bids:    {accepted_total} (strictly 1/round)")
    print(f"Rejected bids:    {rejected_total}")
    print(f"Errors:           {error_total}")
    print(f"Elapsed:          {elapsed:.3f}s")
    print(f"Throughput:       {total_reqs / elapsed:.1f} req/s")
    print(f"Latency p50:      {_percentile(sorted_lat, 50):.2f} ms")
    print(f"Latency p95:      {_percentile(sorted_lat, 95):.2f} ms")
    print(f"Latency p99:      {_percentile(sorted_lat, 99):.2f} ms")


async def main() -> None:
    parser = argparse.ArgumentParser(description="PulseBid concurrent bid storm benchmark")
    parser.add_argument("--url", type=str, default=None, help="Live server URL (e.g. http://127.0.0.1:8000)")
    parser.add_argument("--rounds", type=int, default=20, help="Number of escalating bid rounds")
    parser.add_argument("--concurrency", type=int, default=15, help="Simultaneous bids per round")
    args = parser.parse_args()

    if args.url:
        async with httpx.AsyncClient(base_url=args.url, timeout=15.0) as client:
            await _run_benchmark_against_client(client, args.rounds, args.concurrency)
        return

    with tempfile.TemporaryDirectory() as tmp:
        settings = Settings(
            coordinator_backend="memory",
            database_url=f"sqlite+aiosqlite:///{tmp}/bench.db",
            seed_demo_auctions=False,
            closer_poll_interval_seconds=1.0,
        )
        app = create_app(custom_settings=settings)
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                await _run_benchmark_against_client(client, args.rounds, args.concurrency)


if __name__ == "__main__":
    asyncio.run(main())
