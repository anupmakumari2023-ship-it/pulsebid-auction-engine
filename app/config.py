from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables or .env."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_name: str = "PulseBid Auction Engine"
    environment: str = "development"
    log_level: str = "INFO"

    coordinator_backend: Literal["redis", "memory"] = "memory"
    database_url: str = "sqlite+aiosqlite:///./pulsebid.db"
    redis_url: str = "redis://localhost:6379/0"

    anti_snipe_window_seconds: int = 10
    anti_snipe_extension_seconds: int = 15
    closer_poll_interval_seconds: float = 0.5
    seed_demo_auctions: bool = True
    instance_id: str = "api-1"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached application settings."""
    return Settings()
