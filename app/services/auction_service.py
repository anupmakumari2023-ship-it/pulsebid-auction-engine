from __future__ import annotations

import asyncio
import logging
import random
import uuid
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional

from sqlalchemy import desc, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import selectinload

from app.config import Settings
from app.db.models import AuctionItem, BidRecord
from app.db.session import Database
from app.schemas import AuctionCreate, AuctionOut, BidCreate, BidOut, BidResultOut
from app.services.coordinator import AuctionCoordinator, AuctionRuntimeState, now_ms

logger = logging.getLogger(__name__)


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _dt_to_ms(dt: datetime) -> int:
    return int(_ensure_utc(dt).timestamp() * 1000)


def _ms_to_dt(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc)


def _to_runtime_state(item: AuctionItem) -> AuctionRuntimeState:
    return AuctionRuntimeState(
        auction_id=item.id,
        status=item.status,
        current_price_cents=item.current_price_cents,
        min_increment_cents=item.min_increment_cents,
        highest_bidder_id=item.highest_bidder_id,
        bid_count=item.bid_count,
        ends_at_ms=_dt_to_ms(item.ends_at),
        anti_snipe_enabled=item.anti_snipe_enabled,
        extension_count=item.extension_count,
    )


def _serialize_auction(item: AuctionItem, recent_limit: int = 12) -> AuctionOut:
    sorted_bids = sorted(item.bids, key=lambda b: _ensure_utc(b.created_at), reverse=True)[:recent_limit]
    return AuctionOut(
        id=item.id,
        title=item.title,
        description=item.description,
        category=item.category,
        image_emoji=item.image_emoji,
        starting_price_cents=item.starting_price_cents,
        current_price_cents=item.current_price_cents,
        min_increment_cents=item.min_increment_cents,
        highest_bidder_id=item.highest_bidder_id,
        bid_count=item.bid_count,
        status=item.status,
        anti_snipe_enabled=item.anti_snipe_enabled,
        extension_count=item.extension_count,
        starts_at=_ensure_utc(item.starts_at),
        ends_at=_ensure_utc(item.ends_at),
        closed_at=_ensure_utc(item.closed_at) if item.closed_at else None,
        server_time_ms=now_ms(),
        recent_bids=[
            BidOut(
                id=b.id,
                auction_id=b.auction_id,
                bidder_id=b.bidder_id,
                amount_cents=b.amount_cents,
                created_at=_ensure_utc(b.created_at),
            )
            for b in sorted_bids
        ],
    )


class AuctionService:
    """Orchestrates persistent DB state and atomic Redis/Memory coordination."""

    def __init__(self, db: Database, coordinator: AuctionCoordinator, settings: Settings) -> None:
        self._db = db
        self._coordinator = coordinator
        self._settings = settings
        self._bot_tasks: Dict[str, asyncio.Task[None]] = {}

    async def bootstrap_runtime_state(self) -> None:
        """Sync all active auctions from DB into coordinator and seed demo lots if empty."""
        async with self._db.session_factory() as session:
            result = await session.execute(select(AuctionItem))
            items = list(result.scalars().all())

        if not items and self._settings.seed_demo_auctions:
            await self.seed_demo_auctions()
            return

        for item in items:
            if item.status == "active":
                await self._coordinator.sync_auction(_to_runtime_state(item))

    async def seed_demo_auctions(self) -> List[AuctionOut]:
        """Create initial live demo auctions for immediate interactive testing."""
        demos = [
            AuctionCreate(
                title="NVIDIA RTX 5090 Founders Edition (Sealed)",
                description="Live flash auction with anti-sniping enabled: bids in the last 10s extend the clock by 15s.",
                category="Hardware",
                image_emoji="🖥️",
                starting_price_cents=150_000,
                min_increment_cents=2_500,
                duration_seconds=180,
                anti_snipe_enabled=True,
            ),
            AuctionCreate(
                title="Vintage Leica M6 TTL 35mm Film Camera",
                description="Mint collector body with 50mm Summicron lens. Instant outbid alerts active.",
                category="Photography",
                image_emoji="📷",
                starting_price_cents=220_000,
                min_increment_cents=5_000,
                duration_seconds=240,
                anti_snipe_enabled=True,
            ),
            AuctionCreate(
                title="Mac Studio M4 Ultra Developer Rig",
                description="128GB unified memory workstation. Watch concurrent bot wars test atomic Redis Lua locks!",
                category="Workstations",
                image_emoji="⚡",
                starting_price_cents=300_000,
                min_increment_cents=5_000,
                duration_seconds=90,
                anti_snipe_enabled=True,
            ),
        ]
        created: List[AuctionOut] = []
        for demo in demos:
            created.append(await self.create_auction(demo))
        return created

    async def list_auctions(self) -> List[AuctionOut]:
        """Return all auctions ordered by status (active first) and ending time."""
        async with self._db.session_factory() as session:
            stmt = (
                select(AuctionItem)
                .options(selectinload(AuctionItem.bids))
                .order_by(AuctionItem.status.asc(), AuctionItem.ends_at.asc())
            )
            result = await session.execute(stmt)
            items = list(result.scalars().all())
        return [_serialize_auction(item) for item in items]

    async def get_auction(self, auction_id: str) -> Optional[AuctionOut]:
        """Fetch a single auction with recent bid history."""
        async with self._db.session_factory() as session:
            stmt = (
                select(AuctionItem)
                .options(selectinload(AuctionItem.bids))
                .where(AuctionItem.id == auction_id)
            )
            result = await session.execute(stmt)
            item = result.scalar_one_or_none()
        if item is None:
            return None
        return _serialize_auction(item)

    async def create_auction(self, payload: AuctionCreate) -> AuctionOut:
        """Persist a new auction, register in coordinator, and broadcast creation."""
        now = datetime.now(timezone.utc)
        ends_at = now + timedelta(seconds=payload.duration_seconds)
        item = AuctionItem(
            id=str(uuid.uuid4()),
            title=payload.title,
            description=payload.description,
            category=payload.category,
            image_emoji=payload.image_emoji,
            starting_price_cents=payload.starting_price_cents,
            current_price_cents=payload.starting_price_cents,
            min_increment_cents=payload.min_increment_cents,
            highest_bidder_id=None,
            bid_count=0,
            status="active",
            anti_snipe_enabled=payload.anti_snipe_enabled,
            extension_count=0,
            starts_at=now,
            ends_at=ends_at,
        )
        async with self._db.session_factory() as session:
            session.add(item)
            await session.commit()
            await session.refresh(item)

        await self._coordinator.sync_auction(_to_runtime_state(item))

        out = AuctionOut(
            id=item.id,
            title=item.title,
            description=item.description,
            category=item.category,
            image_emoji=item.image_emoji,
            starting_price_cents=item.starting_price_cents,
            current_price_cents=item.current_price_cents,
            min_increment_cents=item.min_increment_cents,
            highest_bidder_id=item.highest_bidder_id,
            bid_count=item.bid_count,
            status=item.status,
            anti_snipe_enabled=item.anti_snipe_enabled,
            extension_count=item.extension_count,
            starts_at=_ensure_utc(item.starts_at),
            ends_at=_ensure_utc(item.ends_at),
            closed_at=_ensure_utc(item.closed_at) if item.closed_at else None,
            server_time_ms=now_ms(),
            recent_bids=[],
        )

        await self._coordinator.publish_event(
            f"auction:{item.id}:events",
            {
                "type": "auction_created",
                "auction_id": item.id,
                "auction": out.model_dump(mode="json"),
                "server_time_ms": now_ms(),
            },
        )
        return out

    async def place_bid(
        self,
        auction_id: str,
        payload: BidCreate,
        current_ms: Optional[int] = None,
    ) -> BidResultOut:
        """Atomically evaluate and apply a bid, persist to DB, and broadcast."""
        snipe_window_ms = self._settings.anti_snipe_window_seconds * 1000
        snipe_extend_ms = self._settings.anti_snipe_extension_seconds * 1000

        atomic = await self._coordinator.place_bid(
            auction_id=auction_id,
            bidder_id=payload.bidder_id.strip(),
            amount_cents=payload.amount_cents,
            snipe_window_ms=snipe_window_ms,
            snipe_extend_ms=snipe_extend_ms,
            idempotency_key=payload.idempotency_key,
            current_ms=current_ms,
        )

        result_out = BidResultOut(
            accepted=atomic.accepted,
            reason=atomic.reason,
            auction_id=auction_id,
            bidder_id=payload.bidder_id.strip(),
            amount_cents=atomic.current_price_cents if atomic.idempotent_replay else payload.amount_cents,
            previous_winner_id=atomic.previous_winner_id,
            extended=atomic.extended,
            ends_at_ms=atomic.ends_at_ms,
            bid_count=atomic.bid_count,
            idempotent_replay=atomic.idempotent_replay,
        )

        if not atomic.accepted or atomic.idempotent_replay:
            return result_out

        created_at = datetime.now(timezone.utc)
        bid_id = str(uuid.uuid4())
        async with self._db.session_factory() as session:
            db_item = await session.get(AuctionItem, auction_id)
            if db_item is not None:
                db_item.current_price_cents = atomic.current_price_cents
                db_item.highest_bidder_id = atomic.bidder_id
                db_item.bid_count = atomic.bid_count
                db_item.ends_at = _ms_to_dt(atomic.ends_at_ms)
                if atomic.extended:
                    db_item.extension_count += 1

                bid_row = BidRecord(
                    id=bid_id,
                    auction_id=auction_id,
                    bidder_id=atomic.bidder_id,
                    amount_cents=atomic.amount_cents,
                    idempotency_key=payload.idempotency_key,
                    created_at=created_at,
                )
                session.add(bid_row)
                try:
                    await session.commit()
                except IntegrityError:
                    await session.rollback()

        event = {
            "type": "bid_placed",
            "auction_id": auction_id,
            "bid": {
                "id": bid_id,
                "auction_id": auction_id,
                "bidder_id": atomic.bidder_id,
                "amount_cents": atomic.amount_cents,
                "created_at": created_at.isoformat(),
            },
            "current_price_cents": atomic.current_price_cents,
            "highest_bidder_id": atomic.bidder_id,
            "outbid_user_id": atomic.previous_winner_id,
            "bid_count": atomic.bid_count,
            "extended": atomic.extended,
            "ends_at_ms": atomic.ends_at_ms,
            "server_time_ms": now_ms(),
        }
        await self._coordinator.publish_event(f"auction:{auction_id}:events", event)
        return result_out

    async def close_auction(self, auction_id: str, force: bool = False) -> bool:
        """Close an auction atomically and broadcast settlement."""
        res = await self._coordinator.close_auction_atomic(auction_id, force=force)
        if not res.closed_now:
            return False

        closed_at = datetime.now(timezone.utc)
        async with self._db.session_factory() as session:
            db_item = await session.get(AuctionItem, auction_id)
            if db_item is not None and db_item.status == "active":
                db_item.status = "closed"
                db_item.closed_at = closed_at
                db_item.current_price_cents = res.final_price_cents
                db_item.highest_bidder_id = res.highest_bidder_id
                db_item.bid_count = res.bid_count
                await session.commit()

        await self._coordinator.publish_event(
            f"auction:{auction_id}:events",
            {
                "type": "auction_closed",
                "auction_id": auction_id,
                "winner_id": res.highest_bidder_id,
                "final_price_cents": res.final_price_cents,
                "bid_count": res.bid_count,
                "closed_at": closed_at.isoformat(),
                "server_time_ms": now_ms(),
            },
        )
        return True

    async def close_due_auctions(self) -> int:
        """Close all auctions whose timer has expired."""
        due_ids = await self._coordinator.list_due_auction_ids()
        closed_count = 0
        for auction_id in due_ids:
            if await self.close_auction(auction_id, force=False):
                closed_count += 1
        return closed_count

    async def start_bot_simulation(
        self,
        auction_id: str,
        num_bots: int = 5,
        rounds: int = 8,
        delay_ms: int = 350,
    ) -> bool:
        """Launch an async concurrent bot war against an active auction."""
        auction = await self.get_auction(auction_id)
        if auction is None or auction.status != "active":
            return False

        existing = self._bot_tasks.get(auction_id)
        if existing is not None and not existing.done():
            return True

        async def _run_bots() -> None:
            bot_names = [f"Bot-{name}" for name in ["Apex", "Vortex", "Nova", "Blitz", "Echo", "Zenith", "Pulse", "Kairo"]][:num_bots]
            for idx in range(num_bots - len(bot_names)):
                bot_names.append(f"Bot-{idx + 9}")

            for _ in range(rounds):
                latest = await self.get_auction(auction_id)
                if latest is None or latest.status != "active":
                    break

                base_price = latest.current_price_cents
                inc = latest.min_increment_cents
                target_amount = base_price if latest.bid_count == 0 else base_price + inc

                # Deliberately fire multiple bots concurrently at the same target price
                # to demonstrate atomic race-condition handling (strictly 1 winner per round).
                competitors = random.sample(bot_names, k=min(3, len(bot_names)))
                await asyncio.gather(
                    *[
                        self.place_bid(
                            auction_id,
                            BidCreate(
                                bidder_id=bot,
                                amount_cents=target_amount + (inc if random.random() < 0.25 else 0),
                                idempotency_key=f"sim-{uuid.uuid4()}",
                            ),
                        )
                        for bot in competitors
                    ]
                )
                await asyncio.sleep(delay_ms / 1000.0)

        self._bot_tasks[auction_id] = asyncio.create_task(_run_bots())
        return True

    async def shutdown(self) -> None:
        """Cancel any active bot simulation tasks."""
        for task in self._bot_tasks.values():
            if not task.done():
                task.cancel()
        self._bot_tasks.clear()
