from __future__ import annotations

import asyncio
import os
import uuid

import pytest

from app.services.coordinator import AuctionRuntimeState, RedisAuctionCoordinator, now_ms

REDIS_URL = os.getenv("TEST_REDIS_URL")

pytestmark = pytest.mark.skipif(
    not REDIS_URL,
    reason="Set TEST_REDIS_URL (e.g. redis://localhost:6379/0) to run Redis Lua integration tests.",
)


@pytest.mark.asyncio
async def test_redis_lua_atomic_bid_storm_and_pubsub() -> None:
    assert REDIS_URL is not None
    coordinator = RedisAuctionCoordinator(REDIS_URL)
    auction_id = f"redis-test-{uuid.uuid4()}"
    end_ms = now_ms() + 60_000

    try:
        await coordinator.sync_auction(
            AuctionRuntimeState(
                auction_id=auction_id,
                status="active",
                current_price_cents=10_000,
                min_increment_cents=500,
                highest_bidder_id=None,
                bid_count=0,
                ends_at_ms=end_ms,
                anti_snipe_enabled=True,
                extension_count=0,
            )
        )

        # Fire 20 simultaneous bids for the exact same amount -> strictly 1 succeeds in Lua
        results = await asyncio.gather(
            *[
                coordinator.place_bid(
                    auction_id=auction_id,
                    bidder_id=f"bot-{i}",
                    amount_cents=10_000,
                    snipe_window_ms=10_000,
                    snipe_extend_ms=15_000,
                    idempotency_key=f"k-{i}",
                )
                for i in range(20)
            ]
        )

        accepted = [r for r in results if r.accepted]
        rejected = [r for r in results if not r.accepted]
        assert len(accepted) == 1
        assert len(rejected) == 19
        assert all(r.reason == "bid_too_low" for r in rejected)

        # Close atomically via Lua
        close_res = await coordinator.close_auction_atomic(auction_id, force=True)
        assert close_res.closed_now is True
        assert close_res.highest_bidder_id == accepted[0].bidder_id

        # Second close attempt is idempotent/no-op
        second_close = await coordinator.close_auction_atomic(auction_id, force=True)
        assert second_close.closed_now is False
    finally:
        await coordinator.close()
