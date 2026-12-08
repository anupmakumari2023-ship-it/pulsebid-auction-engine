from __future__ import annotations

import asyncio
import json
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, AsyncIterator, Dict, List, Optional, Set


def now_ms() -> int:
    """Return current UTC epoch time in milliseconds."""
    return int(time.time() * 1000)


@dataclass
class AuctionRuntimeState:
    """Fast-path auction state synced between DB and Redis/Memory."""

    auction_id: str
    status: str
    current_price_cents: int
    min_increment_cents: int
    highest_bidder_id: Optional[str]
    bid_count: int
    ends_at_ms: int
    anti_snipe_enabled: bool
    extension_count: int = 0


@dataclass
class AtomicBidResult:
    """Outcome of an atomic bid execution."""

    accepted: bool
    reason: str
    auction_id: str
    bidder_id: str
    amount_cents: int
    previous_winner_id: Optional[str]
    extended: bool
    ends_at_ms: int
    bid_count: int
    current_price_cents: int
    idempotent_replay: bool = False


@dataclass
class AtomicCloseResult:
    """Outcome of an atomic auction close transition."""

    closed_now: bool
    highest_bidder_id: Optional[str]
    final_price_cents: int
    bid_count: int
    ends_at_ms: int


PLACE_BID_LUA = """
local state_key = KEYS[1]
local idem_key = KEYS[2]
local active_zset = KEYS[3]

local auction_id = ARGV[1]
local bidder_id = ARGV[2]
local amount_cents = tonumber(ARGV[3])
local curr_ms = tonumber(ARGV[4])
local snipe_window_ms = tonumber(ARGV[5])
local snipe_extend_ms = tonumber(ARGV[6])
local idempotency_token = ARGV[7]

if redis.call('EXISTS', state_key) == 0 then
    return {0, 'auction_not_found', '', 0, 0, 0, 0, 0}
end

local status = redis.call('HGET', state_key, 'status')
local current_price = tonumber(redis.call('HGET', state_key, 'current_price_cents'))
local min_inc = tonumber(redis.call('HGET', state_key, 'min_increment_cents'))
local highest_bidder = redis.call('HGET', state_key, 'highest_bidder_id') or ''
local bid_count = tonumber(redis.call('HGET', state_key, 'bid_count'))
local ends_at_ms = tonumber(redis.call('HGET', state_key, 'ends_at_ms'))
local anti_snipe = redis.call('HGET', state_key, 'anti_snipe_enabled')
local ext_count = tonumber(redis.call('HGET', state_key, 'extension_count') or '0')

if idempotency_token ~= '' then
    local seen = redis.call('HGET', idem_key, idempotency_token)
    if seen then
        return {1, 'idempotent_replay', highest_bidder, 0, ends_at_ms, bid_count, current_price, 1}
    end
end

if status ~= 'active' then
    return {0, 'auction_closed', highest_bidder, 0, ends_at_ms, bid_count, current_price, 0}
end

if curr_ms >= ends_at_ms then
    return {0, 'auction_expired', highest_bidder, 0, ends_at_ms, bid_count, current_price, 0}
end

if highest_bidder == bidder_id then
    return {0, 'already_highest_bidder', highest_bidder, 0, ends_at_ms, bid_count, current_price, 0}
end

local min_required = current_price
if bid_count > 0 then
    min_required = current_price + min_inc
end

if amount_cents < min_required then
    return {0, 'bid_too_low', highest_bidder, 0, ends_at_ms, bid_count, current_price, 0}
end

local previous_winner = highest_bidder
bid_count = bid_count + 1
local extended = 0

if anti_snipe == '1' and (ends_at_ms - curr_ms) <= snipe_window_ms then
    ends_at_ms = ends_at_ms + snipe_extend_ms
    ext_count = ext_count + 1
    extended = 1
    redis.call('ZADD', active_zset, ends_at_ms, auction_id)
end

redis.call(
    'HSET',
    state_key,
    'current_price_cents', tostring(amount_cents),
    'highest_bidder_id', bidder_id,
    'bid_count', tostring(bid_count),
    'ends_at_ms', tostring(ends_at_ms),
    'extension_count', tostring(ext_count)
)

if idempotency_token ~= '' then
    redis.call('HSET', idem_key, idempotency_token, '1')
    redis.call('EXPIRE', idem_key, 86400)
end

return {1, 'accepted', previous_winner, extended, ends_at_ms, bid_count, amount_cents, 0}
"""

CLOSE_AUCTION_LUA = """
local state_key = KEYS[1]
local active_zset = KEYS[2]
local auction_id = ARGV[1]
local curr_ms = tonumber(ARGV[2])
local force = ARGV[3]

if redis.call('EXISTS', state_key) == 0 then
    return {0, '', 0, 0, 0}
end

local status = redis.call('HGET', state_key, 'status')
local highest_bidder = redis.call('HGET', state_key, 'highest_bidder_id') or ''
local current_price = tonumber(redis.call('HGET', state_key, 'current_price_cents'))
local bid_count = tonumber(redis.call('HGET', state_key, 'bid_count'))
local ends_at_ms = tonumber(redis.call('HGET', state_key, 'ends_at_ms'))

if status == 'active' and (force == '1' or curr_ms >= ends_at_ms) then
    redis.call('HSET', state_key, 'status', 'closed', 'closed_at_ms', tostring(curr_ms))
    redis.call('ZREM', active_zset, auction_id)
    return {1, highest_bidder, current_price, bid_count, ends_at_ms}
end

return {0, highest_bidder, current_price, bid_count, ends_at_ms}
"""


class AuctionCoordinator(ABC):
    """Abstract coordinator for atomic bids, closing locks, and Pub/Sub."""

    @abstractmethod
    async def sync_auction(self, state: AuctionRuntimeState) -> None:
        """Seed or refresh fast-path auction state."""

    @abstractmethod
    async def place_bid(
        self,
        auction_id: str,
        bidder_id: str,
        amount_cents: int,
        snipe_window_ms: int,
        snipe_extend_ms: int,
        idempotency_key: Optional[str] = None,
        current_ms: Optional[int] = None,
    ) -> AtomicBidResult:
        """Atomically validate and apply a bid."""

    @abstractmethod
    async def list_due_auction_ids(self, current_ms: Optional[int] = None) -> List[str]:
        """Return active auction IDs whose end timestamp has passed."""

    @abstractmethod
    async def close_auction_atomic(
        self,
        auction_id: str,
        current_ms: Optional[int] = None,
        force: bool = False,
    ) -> AtomicCloseResult:
        """Atomically transition an active auction to closed."""

    @abstractmethod
    async def publish_event(self, channel: str, payload: Dict[str, Any]) -> None:
        """Publish an event to subscribers on the given channel."""

    @abstractmethod
    async def subscribe_patterns(self, patterns: List[str]) -> AsyncIterator[Dict[str, Any]]:
        """Yield decoded JSON events matching Redis-style glob patterns."""

    @abstractmethod
    async def close(self) -> None:
        """Release underlying connections/resources."""


class InMemoryAuctionCoordinator(AuctionCoordinator):
    """In-process async coordinator using per-auction asyncio locks and queues.

    Provides the exact same semantics as RedisAuctionCoordinator for local
    single-process development and unit testing without requiring a Redis server.
    """

    def __init__(self) -> None:
        self._auctions: Dict[str, AuctionRuntimeState] = {}
        self._locks: Dict[str, asyncio.Lock] = {}
        self._idempotency: Dict[str, Set[str]] = {}
        self._subscribers: Dict[str, Set[asyncio.Queue[Dict[str, Any]]]] = {}
        self._global_lock = asyncio.Lock()

    def _lock_for(self, auction_id: str) -> asyncio.Lock:
        if auction_id not in self._locks:
            self._locks[auction_id] = asyncio.Lock()
        return self._locks[auction_id]

    async def sync_auction(self, state: AuctionRuntimeState) -> None:
        async with self._lock_for(state.auction_id):
            self._auctions[state.auction_id] = state
            self._idempotency.setdefault(state.auction_id, set())

    async def place_bid(
        self,
        auction_id: str,
        bidder_id: str,
        amount_cents: int,
        snipe_window_ms: int,
        snipe_extend_ms: int,
        idempotency_key: Optional[str] = None,
        current_ms: Optional[int] = None,
    ) -> AtomicBidResult:
        curr = current_ms if current_ms is not None else now_ms()
        async with self._lock_for(auction_id):
            state = self._auctions.get(auction_id)
            if state is None:
                return AtomicBidResult(
                    accepted=False,
                    reason="auction_not_found",
                    auction_id=auction_id,
                    bidder_id=bidder_id,
                    amount_cents=amount_cents,
                    previous_winner_id=None,
                    extended=False,
                    ends_at_ms=0,
                    bid_count=0,
                    current_price_cents=0,
                )

            seen_keys = self._idempotency.setdefault(auction_id, set())
            if idempotency_key and idempotency_key in seen_keys:
                return AtomicBidResult(
                    accepted=True,
                    reason="idempotent_replay",
                    auction_id=auction_id,
                    bidder_id=bidder_id,
                    amount_cents=state.current_price_cents,
                    previous_winner_id=state.highest_bidder_id,
                    extended=False,
                    ends_at_ms=state.ends_at_ms,
                    bid_count=state.bid_count,
                    current_price_cents=state.current_price_cents,
                    idempotent_replay=True,
                )

            if state.status != "active":
                return AtomicBidResult(
                    accepted=False,
                    reason="auction_closed",
                    auction_id=auction_id,
                    bidder_id=bidder_id,
                    amount_cents=amount_cents,
                    previous_winner_id=state.highest_bidder_id,
                    extended=False,
                    ends_at_ms=state.ends_at_ms,
                    bid_count=state.bid_count,
                    current_price_cents=state.current_price_cents,
                )

            if curr >= state.ends_at_ms:
                return AtomicBidResult(
                    accepted=False,
                    reason="auction_expired",
                    auction_id=auction_id,
                    bidder_id=bidder_id,
                    amount_cents=amount_cents,
                    previous_winner_id=state.highest_bidder_id,
                    extended=False,
                    ends_at_ms=state.ends_at_ms,
                    bid_count=state.bid_count,
                    current_price_cents=state.current_price_cents,
                )

            if state.highest_bidder_id == bidder_id:
                return AtomicBidResult(
                    accepted=False,
                    reason="already_highest_bidder",
                    auction_id=auction_id,
                    bidder_id=bidder_id,
                    amount_cents=amount_cents,
                    previous_winner_id=state.highest_bidder_id,
                    extended=False,
                    ends_at_ms=state.ends_at_ms,
                    bid_count=state.bid_count,
                    current_price_cents=state.current_price_cents,
                )

            min_required = (
                state.current_price_cents
                if state.bid_count == 0
                else state.current_price_cents + state.min_increment_cents
            )
            if amount_cents < min_required:
                return AtomicBidResult(
                    accepted=False,
                    reason="bid_too_low",
                    auction_id=auction_id,
                    bidder_id=bidder_id,
                    amount_cents=amount_cents,
                    previous_winner_id=state.highest_bidder_id,
                    extended=False,
                    ends_at_ms=state.ends_at_ms,
                    bid_count=state.bid_count,
                    current_price_cents=state.current_price_cents,
                )

            previous_winner = state.highest_bidder_id
            state.current_price_cents = amount_cents
            state.highest_bidder_id = bidder_id
            state.bid_count += 1

            extended = False
            if state.anti_snipe_enabled and (state.ends_at_ms - curr) <= snipe_window_ms:
                state.ends_at_ms += snipe_extend_ms
                state.extension_count += 1
                extended = True

            if idempotency_key:
                seen_keys.add(idempotency_key)

            return AtomicBidResult(
                accepted=True,
                reason="accepted",
                auction_id=auction_id,
                bidder_id=bidder_id,
                amount_cents=amount_cents,
                previous_winner_id=previous_winner,
                extended=extended,
                ends_at_ms=state.ends_at_ms,
                bid_count=state.bid_count,
                current_price_cents=state.current_price_cents,
            )

    async def list_due_auction_ids(self, current_ms: Optional[int] = None) -> List[str]:
        curr = current_ms if current_ms is not None else now_ms()
        return [
            auction_id
            for auction_id, state in list(self._auctions.items())
            if state.status == "active" and state.ends_at_ms <= curr
        ]

    async def close_auction_atomic(
        self,
        auction_id: str,
        current_ms: Optional[int] = None,
        force: bool = False,
    ) -> AtomicCloseResult:
        curr = current_ms if current_ms is not None else now_ms()
        async with self._lock_for(auction_id):
            state = self._auctions.get(auction_id)
            if state is None:
                return AtomicCloseResult(False, None, 0, 0, 0)
            if state.status == "active" and (force or curr >= state.ends_at_ms):
                state.status = "closed"
                return AtomicCloseResult(
                    closed_now=True,
                    highest_bidder_id=state.highest_bidder_id,
                    final_price_cents=state.current_price_cents,
                    bid_count=state.bid_count,
                    ends_at_ms=state.ends_at_ms,
                )
            return AtomicCloseResult(
                closed_now=False,
                highest_bidder_id=state.highest_bidder_id,
                final_price_cents=state.current_price_cents,
                bid_count=state.bid_count,
                ends_at_ms=state.ends_at_ms,
            )

    async def publish_event(self, channel: str, payload: Dict[str, Any]) -> None:
        envelope = {"channel": channel, "data": payload}
        async with self._global_lock:
            queues = list(self._subscribers.get(channel, set()))
            wildcard_queues = list(self._subscribers.get("*", set()))
        for queue in queues + wildcard_queues:
            await queue.put(envelope)

    async def subscribe_patterns(self, patterns: List[str]) -> AsyncIterator[Dict[str, Any]]:
        queue: asyncio.Queue[Dict[str, Any]] = asyncio.Queue()
        keys = ["*" if "*" in p else p for p in patterns]
        async with self._global_lock:
            for key in keys:
                self._subscribers.setdefault(key, set()).add(queue)
        try:
            while True:
                item = await queue.get()
                yield item
        finally:
            async with self._global_lock:
                for key in keys:
                    if key in self._subscribers:
                        self._subscribers[key].discard(queue)

    async def close(self) -> None:
        return None


class RedisAuctionCoordinator(AuctionCoordinator):
    """Redis-backed atomic coordinator using Lua scripts, ZSET timers, and Pub/Sub."""

    ACTIVE_ZSET_KEY = "auction:active_ends"

    def __init__(self, redis_url: str) -> None:
        import redis.asyncio as aioredis

        self._redis = aioredis.from_url(redis_url, decode_responses=True)
        self._place_bid_script = self._redis.register_script(PLACE_BID_LUA)
        self._close_script = self._redis.register_script(CLOSE_AUCTION_LUA)

    @staticmethod
    def _state_key(auction_id: str) -> str:
        return f"auction:state:{auction_id}"

    @staticmethod
    def _idem_key(auction_id: str) -> str:
        return f"auction:idem:{auction_id}"

    async def sync_auction(self, state: AuctionRuntimeState) -> None:
        key = self._state_key(state.auction_id)
        pipe = self._redis.pipeline()
        pipe.hset(
            key,
            mapping={
                "status": state.status,
                "current_price_cents": str(state.current_price_cents),
                "min_increment_cents": str(state.min_increment_cents),
                "highest_bidder_id": state.highest_bidder_id or "",
                "bid_count": str(state.bid_count),
                "ends_at_ms": str(state.ends_at_ms),
                "anti_snipe_enabled": "1" if state.anti_snipe_enabled else "0",
                "extension_count": str(state.extension_count),
            },
        )
        if state.status == "active":
            pipe.zadd(self.ACTIVE_ZSET_KEY, {state.auction_id: state.ends_at_ms})
        else:
            pipe.zrem(self.ACTIVE_ZSET_KEY, state.auction_id)
        await pipe.execute()

    async def place_bid(
        self,
        auction_id: str,
        bidder_id: str,
        amount_cents: int,
        snipe_window_ms: int,
        snipe_extend_ms: int,
        idempotency_key: Optional[str] = None,
        current_ms: Optional[int] = None,
    ) -> AtomicBidResult:
        curr = current_ms if current_ms is not None else now_ms()
        res = await self._place_bid_script(
            keys=[
                self._state_key(auction_id),
                self._idem_key(auction_id),
                self.ACTIVE_ZSET_KEY,
            ],
            args=[
                auction_id,
                bidder_id,
                str(amount_cents),
                str(curr),
                str(snipe_window_ms),
                str(snipe_extend_ms),
                idempotency_key or "",
            ],
        )
        accepted = bool(int(res[0]))
        reason = str(res[1])
        prev_winner = str(res[2]) or None
        extended = bool(int(res[3]))
        ends_at_ms = int(res[4])
        bid_count = int(res[5])
        current_price_cents = int(res[6])
        replay = bool(int(res[7]))

        return AtomicBidResult(
            accepted=accepted,
            reason=reason,
            auction_id=auction_id,
            bidder_id=bidder_id,
            amount_cents=current_price_cents if replay else amount_cents,
            previous_winner_id=prev_winner,
            extended=extended,
            ends_at_ms=ends_at_ms,
            bid_count=bid_count,
            current_price_cents=current_price_cents,
            idempotent_replay=replay,
        )

    async def list_due_auction_ids(self, current_ms: Optional[int] = None) -> List[str]:
        curr = current_ms if current_ms is not None else now_ms()
        return list(await self._redis.zrangebyscore(self.ACTIVE_ZSET_KEY, "-inf", curr))

    async def close_auction_atomic(
        self,
        auction_id: str,
        current_ms: Optional[int] = None,
        force: bool = False,
    ) -> AtomicCloseResult:
        curr = current_ms if current_ms is not None else now_ms()
        res = await self._close_script(
            keys=[self._state_key(auction_id), self.ACTIVE_ZSET_KEY],
            args=[auction_id, str(curr), "1" if force else "0"],
        )
        return AtomicCloseResult(
            closed_now=bool(int(res[0])),
            highest_bidder_id=str(res[1]) or None,
            final_price_cents=int(res[2]),
            bid_count=int(res[3]),
            ends_at_ms=int(res[4]),
        )

    async def publish_event(self, channel: str, payload: Dict[str, Any]) -> None:
        await self._redis.publish(channel, json.dumps(payload))

    async def subscribe_patterns(self, patterns: List[str]) -> AsyncIterator[Dict[str, Any]]:
        pubsub = self._redis.pubsub()
        await pubsub.psubscribe(*patterns)
        try:
            async for message in pubsub.listen():
                if message.get("type") not in ("pmessage", "message"):
                    continue
                raw = message.get("data")
                if not isinstance(raw, str):
                    continue
                try:
                    data = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                yield {"channel": message.get("channel", ""), "data": data}
        finally:
            await pubsub.punsubscribe(*patterns)
            await pubsub.close()

    async def close(self) -> None:
        await self._redis.close()
