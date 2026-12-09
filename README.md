# ⚡ PulseBid — Real-Time Distributed Bidding & Auction Engine

[![CI](https://github.com/kanupma93-sketch/pulsebid-auction-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/kanupma93-sketch/pulsebid-auction-engine/actions/workflows/ci.yml)

A production-style real-time auction & flash-sale engine built with **FastAPI**, **WebSockets**, **Redis (Lua atomic scripts + Pub/Sub)**, **PostgreSQL (async SQLAlchemy + asyncpg)**, and **Docker**.

Includes an interactive live dark-mode bidding arena with millisecond countdowns, instant **"You were outbid!"** alerts, anti-sniping timer extensions, and a one-click **Concurrent Bot War** simulator.

---

## Architecture

```mermaid
flowchart LR
    ClientA["Browser / WS Client A"] <-->|"WebSocket"| API1["FastAPI Instance 1"]
    ClientB["Browser / WS Client B"] <-->|"WebSocket"| API2["FastAPI Instance 2"]

    API1 -->|"Atomic Lua Bid + ZSET"| Redis[("Redis 7\nLua + Pub/Sub")]
    API2 -->|"Atomic Lua Bid + ZSET"| Redis
    Redis -->|"Pub/Sub Fan-out"| API1
    Redis -->|"Pub/Sub Fan-out"| API2

    API1 -->|"Async SQLAlchemy"| PG[("PostgreSQL 16")]
    API2 -->|"Async SQLAlchemy"| PG
```

### Key Engineering Highlights
1. **Zero Race Conditions via Redis Lua Scripts (`app/services/coordinator.py`)**
   - `PLACE_BID_LUA` atomically checks auction status, expiry timestamp, self-outbid prevention, minimum bid increment, and idempotency keys inside a single Redis execution step.
   - If 50 concurrent users click "Bid" at the exact same millisecond, strictly **1** wins and **49** receive an immediate `bid_too_low` rejection.
2. **Horizontal WebSocket Scaling via Redis Pub/Sub (`app/services/ws_manager.py`)**
   - Every FastAPI replica subscribes to `auction:*:events`. A bid submitted to `api-1` is immediately broadcast to WebSocket clients connected to `api-2`.
3. **Anti-Sniping Protection**
   - Bids placed within the final 10 seconds automatically extend the auction deadline by 15 seconds (`ends_at_ms`), updating the Redis sorted set (`auction:active_ends`) atomically.
4. **Automatic Auction Closer (`app/services/auction_closer.py`)**
   - Background worker polls due auctions and executes `CLOSE_AUCTION_LUA` so only one replica ever settles and broadcasts `auction_closed`.
5. **Idempotency Keys**
   - Prevents duplicate bid charges/records on client network retries.

---

## Quick Start (Local Demo — No Docker Required)

By default (`.env.example`), the app uses an in-process `asyncio.Lock` coordinator with the exact same atomic semantics plus SQLite (`aiosqlite`), so you can run and see the live UI immediately:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

uvicorn app.main:app --reload
```

Open **http://127.0.0.1:8000** in two browser tabs, switch the bidder handle (e.g., `Alice` vs `Bob`), or click **Simulate Bot War** to watch concurrent bids battle in real time!

---

## Full Distributed Stack (Docker Compose: 2x FastAPI + Redis 7 + PostgreSQL 16)

```bash
docker compose up --build
```

- **API Replica 1:** http://localhost:8000
- **API Replica 2:** http://localhost:8001
- **Swagger / OpenAPI Docs:** http://localhost:8000/docs

Open `http://localhost:8000` in one browser tab and `http://localhost:8001` in another—place a bid on Replica 1 and watch it appear live via Redis Pub/Sub on Replica 2.

---

## Run Tests & Concurrency Benchmark

```bash
pytest -v
python scripts/benchmark.py
```

### Sample Benchmark (`scripts/benchmark.py`)
Running 20 escalating bid rounds with 15 simultaneous bidders per round (`300` concurrent requests via `httpx.AsyncClient` ASGI transport, `memory` coordinator + SQLite `aiosqlite`):
- **Accepted bids:** `20` (strictly 1 winner per round, `0` race-condition double-accepts)
- **Rejected bids:** `280`
- **Errors:** `0`
- **Throughput:** `627.5 req/s` (`0.478s` total)
- **Latency:** `p50 = 1.00 ms`, `p95 = 22.69 ms`, `p99 = 24.68 ms`

You can also benchmark a running server (including Docker + Redis + Postgres):
```bash
python scripts/benchmark.py --url http://127.0.0.1:8000 --rounds 25 --concurrency 20
```
