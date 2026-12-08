from __future__ import annotations

import asyncio
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.schemas import AuctionCreate, BidCreate
from app.services.coordinator import now_ms


def _make_test_settings(tmp_path: Path, **overrides: object) -> Settings:
    db_file = tmp_path / "test_auction.db"
    defaults = {
        "coordinator_backend": "memory",
        "database_url": f"sqlite+aiosqlite:///{db_file}",
        "seed_demo_auctions": False,
        "anti_snipe_window_seconds": 10,
        "anti_snipe_extension_seconds": 15,
        "closer_poll_interval_seconds": 0.1,
    }
    defaults.update(overrides)
    return Settings(**defaults)


@pytest.mark.asyncio
async def test_concurrent_bid_race_condition_allows_strictly_one_winner(tmp_path: Path) -> None:
    app = create_app(custom_settings=_make_test_settings(tmp_path))
    async with app.router.lifespan_context(app):
        service = app.state.auction_service
        auction = await service.create_auction(
            AuctionCreate(
                title="GPU Race Test",
                starting_price_cents=10_000,
                min_increment_cents=500,
                duration_seconds=60,
            )
        )

        # Fire 25 concurrent bids for the exact same opening price
        results = await asyncio.gather(
            *[
                service.place_bid(
                    auction.id,
                    BidCreate(bidder_id=f"user-{i}", amount_cents=10_000),
                )
                for i in range(25)
            ]
        )

        accepted = [r for r in results if r.accepted]
        rejected = [r for r in results if not r.accepted]
        assert len(accepted) == 1
        assert len(rejected) == 24
        assert all(r.reason == "bid_too_low" for r in rejected)

        refreshed = await service.get_auction(auction.id)
        assert refreshed is not None
        assert refreshed.bid_count == 1
        assert refreshed.highest_bidder_id == accepted[0].bidder_id


@pytest.mark.asyncio
async def test_increment_self_outbid_and_idempotency(tmp_path: Path) -> None:
    app = create_app(custom_settings=_make_test_settings(tmp_path))
    async with app.router.lifespan_context(app):
        service = app.state.auction_service
        auction = await service.create_auction(
            AuctionCreate(
                title="Leica Camera",
                starting_price_cents=50_000,
                min_increment_cents=1_000,
                duration_seconds=120,
            )
        )

        first = await service.place_bid(
            auction.id,
            BidCreate(bidder_id="Alice", amount_cents=50_000, idempotency_key="req-1"),
        )
        assert first.accepted is True
        assert first.previous_winner_id is None

        # Duplicate retry with same idempotency_key should replay cleanly
        replay = await service.place_bid(
            auction.id,
            BidCreate(bidder_id="Alice", amount_cents=50_000, idempotency_key="req-1"),
        )
        assert replay.accepted is True
        assert replay.idempotent_replay is True
        assert replay.bid_count == 1

        # Alice cannot outbid herself
        self_bid = await service.place_bid(
            auction.id,
            BidCreate(bidder_id="Alice", amount_cents=55_000),
        )
        assert self_bid.accepted is False
        assert self_bid.reason == "already_highest_bidder"

        # Bob bidding below current + min_increment is rejected
        low_bid = await service.place_bid(
            auction.id,
            BidCreate(bidder_id="Bob", amount_cents=50_500),
        )
        assert low_bid.accepted is False
        assert low_bid.reason == "bid_too_low"

        # Bob bidding valid amount succeeds and records Alice as outbid
        bob_bid = await service.place_bid(
            auction.id,
            BidCreate(bidder_id="Bob", amount_cents=51_000),
        )
        assert bob_bid.accepted is True
        assert bob_bid.previous_winner_id == "Alice"
        assert bob_bid.bid_count == 2


@pytest.mark.asyncio
async def test_anti_snipe_extension_and_auto_close(tmp_path: Path) -> None:
    app = create_app(custom_settings=_make_test_settings(tmp_path))
    async with app.router.lifespan_context(app):
        service = app.state.auction_service
        auction = await service.create_auction(
            AuctionCreate(
                title="Flash Drop",
                starting_price_cents=10_000,
                min_increment_cents=500,
                duration_seconds=8,  # Inside the 10s anti-snipe window
                anti_snipe_enabled=True,
            )
        )
        original_end_ms = int(auction.ends_at.timestamp() * 1000)

        snipe = await service.place_bid(
            auction.id,
            BidCreate(bidder_id="Charlie", amount_cents=10_000),
        )
        assert snipe.accepted is True
        assert snipe.extended is True
        assert snipe.ends_at_ms == original_end_ms + 15_000

        # Force close settles the auction and blocks future bids
        closed = await service.close_auction(auction.id, force=True)
        assert closed is True

        late_bid = await service.place_bid(
            auction.id,
            BidCreate(bidder_id="Bob", amount_cents=15_000),
        )
        assert late_bid.accepted is False
        assert late_bid.reason == "auction_closed"


@pytest.mark.asyncio
async def test_automatic_closer_closes_expired_auction(tmp_path: Path) -> None:
    app = create_app(custom_settings=_make_test_settings(tmp_path))
    async with app.router.lifespan_context(app):
        service = app.state.auction_service
        coordinator = app.state.coordinator

        auction = await service.create_auction(
            AuctionCreate(
                title="Expiring Item",
                starting_price_cents=5_000,
                min_increment_cents=500,
                duration_seconds=5,
                anti_snipe_enabled=False,
            )
        )
        await service.place_bid(
            auction.id,
            BidCreate(bidder_id="Alice", amount_cents=5_000),
        )

        # Simulate time passing beyond end time in coordinator
        future_ms = now_ms() + 10_000
        due_ids = await coordinator.list_due_auction_ids(current_ms=future_ms)
        assert auction.id in due_ids

        res = await coordinator.close_auction_atomic(auction.id, current_ms=future_ms)
        assert res.closed_now is True
        assert res.highest_bidder_id == "Alice"
        assert res.final_price_cents == 5_000


def test_http_and_websocket_live_outbid_broadcast(tmp_path: Path) -> None:
    app = create_app(custom_settings=_make_test_settings(tmp_path))
    with TestClient(app) as client:
        create_resp = client.post(
            "/api/auctions",
            json={
                "title": "Live WS Test Lot",
                "starting_price_cents": 20000,
                "min_increment_cents": 1000,
                "duration_seconds": 60,
            },
        )
        assert create_resp.status_code == 201
        auction_id = create_resp.json()["id"]

        with client.websocket_connect("/ws/auctions") as ws:
            snapshot = ws.receive_json()
            assert snapshot["type"] == "snapshot"
            assert any(a["id"] == auction_id for a in snapshot["auctions"])

            r1 = client.post(
                f"/api/auctions/{auction_id}/bids",
                json={"bidder_id": "Alice", "amount_cents": 20000},
            )
            assert r1.status_code == 200
            assert r1.json()["accepted"] is True

            ev1 = ws.receive_json()
            assert ev1["type"] == "bid_placed"
            assert ev1["highest_bidder_id"] == "Alice"
            assert ev1["outbid_user_id"] is None

            r2 = client.post(
                f"/api/auctions/{auction_id}/bids",
                json={"bidder_id": "Bob", "amount_cents": 21000},
            )
            assert r2.status_code == 200
            assert r2.json()["accepted"] is True

            ev2 = ws.receive_json()
            assert ev2["type"] == "bid_placed"
            assert ev2["highest_bidder_id"] == "Bob"
            assert ev2["outbid_user_id"] == "Alice"


def test_dashboard_html_health_and_bot_simulation(tmp_path: Path) -> None:
    app = create_app(custom_settings=_make_test_settings(tmp_path, seed_demo_auctions=True))
    with TestClient(app) as client:
        html = client.get("/")
        assert html.status_code == 200
        assert "PulseBid Live Auction Engine" in html.text

        health = client.get("/health")
        assert health.status_code == 200
        assert health.json()["status"] == "ok"

        auctions = client.get("/api/auctions").json()
        assert len(auctions) == 3

        sim = client.post(
            f"/api/auctions/{auctions[0]['id']}/simulate",
            json={"num_bots": 4, "rounds": 2, "delay_ms": 20},
        )
        assert sim.status_code == 200
        assert sim.json()["simulation_started"] is True

