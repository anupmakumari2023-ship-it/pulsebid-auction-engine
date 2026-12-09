# ⚡ PulseBid — Real-Time Distributed Bidding & Auction Engine

[![CI](https://github.com/anupmakumari2023-ship-it/pulsebid-auction-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/anupmakumari2023-ship-it/pulsebid-auction-engine/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/Python-3.9+-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115+-009688?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![Redis](https://img.shields.io/badge/Redis-Lua_%2B_Pub%2FSub-DC382D?logo=redis&logoColor=white)](https://redis.io/)
[![Tests](https://img.shields.io/badge/Tests-6_Passed_Local_%7C_7_in_CI-success)](#-run-tests--concurrency-benchmark)

A production-style real-time auction and flash-sale backend built with **FastAPI**, **WebSockets**, **Redis (atomic Lua scripts + Pub/Sub)**, **PostgreSQL (async SQLAlchemy + `asyncpg`)**, and **Docker Compose**. Includes a live interactive bidding arena with millisecond countdowns, instant **"You were outbid!"** alerts, anti-sniping timer extensions, and a one-click **Concurrent Bot War** simulator.

---

## 🎯 Problem Statement & Objectives

- **Problem Statement:** Naive check-then-write database transactions break under concurrent flash-sale bidding, causing race conditions, double-accepted bids, stale UI prices across API replicas, and duplicate charges on network retries.
- **Objectives:**
  1. Guarantee **zero race conditions** via atomic Redis Lua evaluation (`PLACE_BID_LUA`, `CLOSE_AUCTION_LUA`).
  2. Scale real-time WebSocket updates horizontally across multiple FastAPI instances via Redis Pub/Sub (`auction:*:events`).
  3. Prevent last-second sniping and duplicate retry submissions via anti-sniping deadline extensions and idempotency keys.
  4. Provide a zero-Docker local fallback (`asyncio.Lock` + SQLite `aiosqlite`) so reviewers can run and benchmark immediately.

---

## 🏗️ Architecture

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
1. **Zero Race Conditions (`app/services/coordinator.py`):** `PLACE_BID_LUA` atomically verifies auction status, expiry timestamp, self-outbid prevention, minimum increment, and idempotency keys inside a single Redis step.
2. **Horizontal WebSocket Fan-Out (`app/services/ws_manager.py`):** Subscribes each FastAPI replica to `auction:*:events` so bids on `api-1` broadcast instantly to clients on `api-2`.
3. **Anti-Sniping Protection:** Bids placed within the final 10 seconds automatically extend `ends_at_ms` by 15 seconds in Redis sorted set `auction:active_ends`.
4. **Automatic Auction Closer (`app/services/auction_closer.py`):** Background worker settles expired auctions atomically via `CLOSE_AUCTION_LUA`.

---

## 📂 Folder Structure

```text
pulsebid-auction-engine/
├── .github/workflows/ci.yml   # GitHub Actions CI (Ruff + Pytest + Redis 7 service)
├── app/
│   ├── services/              # Redis/memory coordinators, WebSocket manager, closer
│   └── main.py                # FastAPI routes, WebSockets & embedded UI
├── scripts/
│   └── benchmark.py           # Async concurrency & tail-latency benchmark
├── tests/
│   ├── test_auction_engine.py # Unit & WebSocket integration tests
│   └── test_redis_coordinator.py
├── Dockerfile
├── docker-compose.yml         # 2x FastAPI + Redis 7 + PostgreSQL 16
├── pyproject.toml
└── requirements.txt
```

---

## 🛠️ Installation & Quick Start

### Option 1: Local Demo (No Docker Required)
```bash
git clone https://github.com/anupmakumari2023-ship-it/pulsebid-auction-engine.git
cd pulsebid-auction-engine

python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --reload
```
Open **http://127.0.0.1:8000** in two tabs (`Alice` vs `Bob`) or click **Simulate Bot War**.

### Option 2: Full Distributed Stack (Docker Compose)
```bash
docker compose up --build
```
- **API Replica 1:** `http://localhost:8000`
- **API Replica 2:** `http://localhost:8001`
- **OpenAPI / Swagger Docs:** `http://localhost:8000/docs`

---

## 🧪 Run Tests & Concurrency Benchmark

```bash
pytest -v
python scripts/benchmark.py
```

### Verified Local Results
- **Pytest (`tests/`):** `6 passed, 1 skipped` locally (`test_redis_coordinator.py` runs in CI against live `redis:7-alpine`).
- **Concurrency Benchmark (`scripts/benchmark.py` — 20 escalating rounds × 15 simultaneous bidders = 300 concurrent requests):**
  - **Accepted bids:** `20` (strictly `1` winner per round, `0` race-condition double-accepts)
  - **Rejected bids:** `280` | **Errors:** `0`
  - **Measured Throughput:** `582.8 req/s` (`0.515s` elapsed)
  - **Measured Latency:** `p50 = 1.02 ms`, `p95 = 23.05 ms`, `p99 = 27.24 ms`

---

## ⚠️ Known Limitations & Future Improvements

- **Single-Region Redis:** Distributed consensus assumes a primary Redis instance; Redis Sentinel/Cluster failover would strengthen high availability.
- **Future Scope:** JWT bidder authentication, payment-intent pre-authorization holds, and Prometheus/Grafana latency dashboards.

---

## 👩‍💻 Author & Contact

**Anupma Kumari**  
*B.Tech in Computer Science and Business Systems, Vellore Institute of Technology (VIT)*  
- **GitHub:** [@anupmakumari2023-ship-it](https://github.com/anupmakumari2023-ship-it)
- **Email:** [kanupma93@gmail.com](mailto:kanupma93@gmail.com)
- **Academic Email:** [anupma.kumari2023@vitstudent.ac.in](mailto:anupma.kumari2023@vitstudent.ac.in)
