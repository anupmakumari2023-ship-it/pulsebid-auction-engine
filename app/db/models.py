from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import List, Optional

from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


def utc_now() -> datetime:
    """Return timezone-aware UTC timestamp."""
    return datetime.now(timezone.utc)


class Base(DeclarativeBase):
    """Base ORM class for all database models."""


class AuctionItem(Base):
    """Persistent auction lot state stored in PostgreSQL/SQLite."""

    __tablename__ = "auction_items"

    id: Mapped[str] = mapped_column(
        String(36),
        primary_key=True,
        default=lambda: str(uuid.uuid4()),
    )
    title: Mapped[str] = mapped_column(String(160), nullable=False)
    description: Mapped[str] = mapped_column(Text, default="", nullable=False)
    category: Mapped[str] = mapped_column(String(64), default="Collectibles", nullable=False)
    image_emoji: Mapped[str] = mapped_column(String(16), default="⚡", nullable=False)

    starting_price_cents: Mapped[int] = mapped_column(BigInteger, nullable=False)
    current_price_cents: Mapped[int] = mapped_column(BigInteger, nullable=False)
    min_increment_cents: Mapped[int] = mapped_column(BigInteger, default=500, nullable=False)

    highest_bidder_id: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    bid_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    status: Mapped[str] = mapped_column(String(24), default="active", nullable=False, index=True)
    anti_snipe_enabled: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    extension_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)

    starts_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)
    ends_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, index=True)
    closed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)

    bids: Mapped[List["BidRecord"]] = relationship(
        back_populates="auction",
        cascade="all, delete-orphan",
        order_by="desc(BidRecord.created_at)",
    )


class BidRecord(Base):
    """Immutable audit log of accepted bids for an auction."""

    __tablename__ = "bid_records"
    __table_args__ = (
        UniqueConstraint("auction_id", "idempotency_key", name="uq_bid_auction_idempotency"),
        Index("ix_bid_auction_created", "auction_id", "created_at"),
    )

    id: Mapped[str] = mapped_column(
        String(36),
        primary_key=True,
        default=lambda: str(uuid.uuid4()),
    )
    auction_id: Mapped[str] = mapped_column(
        String(36),
        ForeignKey("auction_items.id", ondelete="CASCADE"),
        nullable=False,
    )
    bidder_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    amount_cents: Mapped[int] = mapped_column(BigInteger, nullable=False)
    idempotency_key: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)

    auction: Mapped["AuctionItem"] = relationship(back_populates="bids")
