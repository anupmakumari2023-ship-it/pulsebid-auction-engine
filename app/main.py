from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from pathlib import Path
from typing import AsyncIterator, Optional

from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from app.api.routes import router
from app.config import Settings, get_settings
from app.db.session import Database
from app.services.auction_closer import AuctionCloserWorker
from app.services.auction_service import AuctionService
from app.services.coordinator import (
    AuctionCoordinator,
    InMemoryAuctionCoordinator,
    RedisAuctionCoordinator,
)
from app.services.ws_manager import WebSocketHub

STATIC_DIR = Path(__file__).resolve().parent / "static"


def create_coordinator(settings: Settings) -> AuctionCoordinator:
    """Instantiate Redis or in-memory coordinator based on configuration."""
    if settings.coordinator_backend == "redis":
        return RedisAuctionCoordinator(settings.redis_url)
    return InMemoryAuctionCoordinator()


def create_app(
    custom_settings: Optional[Settings] = None,
    custom_coordinator: Optional[AuctionCoordinator] = None,
) -> FastAPI:
    """Application factory for PulseBid Auction Engine."""
    settings = custom_settings or get_settings()
    logging.basicConfig(
        level=getattr(logging, settings.log_level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        db = Database(settings.database_url)
        await db.init_schema()

        coordinator = custom_coordinator or create_coordinator(settings)
        service = AuctionService(db=db, coordinator=coordinator, settings=settings)
        await service.bootstrap_runtime_state()

        ws_hub = WebSocketHub(coordinator=coordinator)
        await ws_hub.start()

        closer = AuctionCloserWorker(
            service=service,
            poll_interval_seconds=settings.closer_poll_interval_seconds,
        )
        await closer.start()

        app.state.settings = settings
        app.state.db = db
        app.state.coordinator = coordinator
        app.state.auction_service = service
        app.state.ws_hub = ws_hub
        app.state.closer = closer

        try:
            yield
        finally:
            await closer.stop()
            await ws_hub.stop()
            await service.shutdown()
            await coordinator.close()
            await db.close()

    app = FastAPI(
        title=settings.app_name,
        version="0.1.0",
        lifespan=lifespan,
    )
    app.include_router(router)

    if STATIC_DIR.exists():
        app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    @app.get("/", include_in_schema=False)
    async def index() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html")

    return app


app = create_app()
