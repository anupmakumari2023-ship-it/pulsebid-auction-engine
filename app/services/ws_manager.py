from __future__ import annotations

import asyncio
import contextlib
import logging
from typing import Any, Dict, Optional, Set

from fastapi import WebSocket

from app.services.coordinator import AuctionCoordinator

logger = logging.getLogger(__name__)


class WebSocketHub:
    """Manages local WebSocket connections and fans out Pub/Sub events.

    Every FastAPI replica subscribes to `auction:*:events` so a bid accepted
    on replica A is immediately pushed to WebSocket clients connected to replica B.
    """

    def __init__(self, coordinator: AuctionCoordinator) -> None:
        self._coordinator = coordinator
        self._lobby_clients: Set[WebSocket] = set()
        self._room_clients: Dict[str, Set[WebSocket]] = {}
        self._lock = asyncio.Lock()
        self._listener_task: Optional[asyncio.Task[None]] = None

    async def start(self) -> None:
        """Start background Pub/Sub subscriber loop."""
        if self._listener_task is None or self._listener_task.done():
            self._listener_task = asyncio.create_task(self._consume_pubsub())

    async def stop(self) -> None:
        """Stop background Pub/Sub subscriber loop."""
        if self._listener_task is not None:
            self._listener_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._listener_task
            self._listener_task = None

    async def connect(self, websocket: WebSocket, auction_id: Optional[str] = None) -> None:
        await websocket.accept()
        async with self._lock:
            if auction_id is None:
                self._lobby_clients.add(websocket)
            else:
                self._room_clients.setdefault(auction_id, set()).add(websocket)

    async def disconnect(self, websocket: WebSocket, auction_id: Optional[str] = None) -> None:
        async with self._lock:
            if auction_id is None:
                self._lobby_clients.discard(websocket)
            elif auction_id in self._room_clients:
                self._room_clients[auction_id].discard(websocket)
                if not self._room_clients[auction_id]:
                    del self._room_clients[auction_id]

    async def _consume_pubsub(self) -> None:
        while True:
            try:
                async for envelope in self._coordinator.subscribe_patterns(["auction:*:events"]):
                    payload = envelope.get("data")
                    if not isinstance(payload, dict):
                        continue
                    target_auction_id = payload.get("auction_id")
                    await self._fanout(payload, target_auction_id)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("PubSub consumer error, retrying in 1s: %s", exc)
                await asyncio.sleep(1.0)

    async def _fanout(self, payload: Dict[str, Any], auction_id: Optional[str]) -> None:
        async with self._lock:
            targets = list(self._lobby_clients)
            if auction_id and auction_id in self._room_clients:
                targets.extend(self._room_clients[auction_id])

        dead: list[tuple[WebSocket, Optional[str]]] = []
        for ws in targets:
            try:
                await ws.send_json(payload)
            except Exception:
                dead.append((ws, auction_id))
                dead.append((ws, None))

        if dead:
            async with self._lock:
                for ws, room in dead:
                    if room is None:
                        self._lobby_clients.discard(ws)
                    elif room in self._room_clients:
                        self._room_clients[room].discard(ws)
