from __future__ import annotations

import asyncio
import contextlib
import logging
from typing import Optional

from app.services.auction_service import AuctionService

logger = logging.getLogger(__name__)


class AuctionCloserWorker:
    """Background worker that automatically closes expired auctions."""

    def __init__(self, service: AuctionService, poll_interval_seconds: float = 0.5) -> None:
        self._service = service
        self._poll_interval = poll_interval_seconds
        self._task: Optional[asyncio.Task[None]] = None

    async def start(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def _loop(self) -> None:
        while True:
            try:
                await self._service.close_due_auctions()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("AuctionCloserWorker iteration error: %s", exc)
            await asyncio.sleep(self._poll_interval)
