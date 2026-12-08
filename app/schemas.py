from __future__ import annotations

from datetime import datetime
from typing import List, Optional

from pydantic import BaseModel, Field


class AuctionCreate(BaseModel):
    """Payload to create a new live auction lot."""

    title: str = Field(..., min_length=3, max_length=160)
    description: str = Field(default="", max_length=1000)
    category: str = Field(default="Tech & Collectibles", max_length=64)
    image_emoji: str = Field(default="⚡", max_length=16)
    starting_price_cents: int = Field(..., gt=0, le=100_000_000)
    min_increment_cents: int = Field(default=500, gt=0, le=10_000_000)
    duration_seconds: int = Field(default=60, ge=5, le=86_400)
    anti_snipe_enabled: bool = Field(default=True)


class BidCreate(BaseModel):
    """Payload to place a bid on an active auction."""

    bidder_id: str = Field(..., min_length=1, max_length=64)
    amount_cents: int = Field(..., gt=0, le=1_000_000_000)
    idempotency_key: Optional[str] = Field(default=None, max_length=128)


class BidOut(BaseModel):
    """Serialized bid event or record."""

    id: str
    auction_id: str
    bidder_id: str
    amount_cents: int
    created_at: datetime


class AuctionOut(BaseModel):
    """Serialized live auction item."""

    id: str
    title: str
    description: str
    category: str
    image_emoji: str
    starting_price_cents: int
    current_price_cents: int
    min_increment_cents: int
    highest_bidder_id: Optional[str]
    bid_count: int
    status: str
    anti_snipe_enabled: bool
    extension_count: int
    starts_at: datetime
    ends_at: datetime
    closed_at: Optional[datetime]
    server_time_ms: int
    recent_bids: List[BidOut] = Field(default_factory=list)


class BidResultOut(BaseModel):
    """Response returned after placing a bid."""

    accepted: bool
    reason: str
    auction_id: str
    bidder_id: str
    amount_cents: int
    previous_winner_id: Optional[str] = None
    extended: bool = False
    ends_at_ms: int
    bid_count: int
    idempotent_replay: bool = False


class BotSimulationRequest(BaseModel):
    """Request to trigger an automated concurrent bot bidding battle."""

    num_bots: int = Field(default=5, ge=2, le=20)
    rounds: int = Field(default=8, ge=1, le=30)
    delay_ms: int = Field(default=350, ge=20, le=5000)
