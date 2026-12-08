from __future__ import annotations

from typing import List, Optional

from fastapi import APIRouter, Body, HTTPException, Request, WebSocket, WebSocketDisconnect, status

from app.schemas import AuctionCreate, AuctionOut, BidCreate, BidResultOut, BotSimulationRequest
from app.services.auction_service import AuctionService
from app.services.coordinator import now_ms
from app.services.ws_manager import WebSocketHub

router = APIRouter()


def _get_service(request: Request) -> AuctionService:
    return request.app.state.auction_service


def _get_ws_hub(websocket: WebSocket) -> WebSocketHub:
    return websocket.app.state.ws_hub


def _get_ws_service(websocket: WebSocket) -> AuctionService:
    return websocket.app.state.auction_service


@router.get("/health")
async def health(request: Request) -> dict:
    """Health check reporting coordinator backend and server timestamp."""
    settings = request.app.state.settings
    return {
        "status": "ok",
        "backend": settings.coordinator_backend,
        "instance_id": settings.instance_id,
        "server_time_ms": now_ms(),
    }


@router.get("/api/auctions", response_model=List[AuctionOut])
async def list_auctions(request: Request) -> List[AuctionOut]:
    """List all active and closed auctions."""
    return await _get_service(request).list_auctions()


@router.post("/api/auctions", response_model=AuctionOut, status_code=status.HTTP_201_CREATED)
async def create_auction(payload: AuctionCreate, request: Request) -> AuctionOut:
    """Create a new live auction lot."""
    return await _get_service(request).create_auction(payload)


@router.get("/api/auctions/{auction_id}", response_model=AuctionOut)
async def get_auction(auction_id: str, request: Request) -> AuctionOut:
    """Get details and recent bid history for an auction."""
    auction = await _get_service(request).get_auction(auction_id)
    if auction is None:
        raise HTTPException(status_code=404, detail="Auction not found")
    return auction


@router.post("/api/auctions/{auction_id}/bids", response_model=BidResultOut)
async def place_bid(auction_id: str, payload: BidCreate, request: Request) -> BidResultOut:
    """Place an atomic bid on an active auction."""
    result = await _get_service(request).place_bid(auction_id, payload)
    if not result.accepted and result.reason == "auction_not_found":
        raise HTTPException(status_code=404, detail="Auction not found")
    return result


@router.post("/api/auctions/{auction_id}/close")
async def close_auction(auction_id: str, request: Request) -> dict:
    """Force-close an active auction immediately."""
    service = _get_service(request)
    auction = await service.get_auction(auction_id)
    if auction is None:
        raise HTTPException(status_code=404, detail="Auction not found")
    closed = await service.close_auction(auction_id, force=True)
    return {"auction_id": auction_id, "closed_now": closed}


@router.post("/api/auctions/{auction_id}/simulate")
async def simulate_bots(
    auction_id: str,
    request: Request,
    body: Optional[BotSimulationRequest] = Body(default=None),
) -> dict:
    """Launch concurrent bot bidders on an auction to showcase race-condition safety."""
    cfg = body or BotSimulationRequest()
    started = await _get_service(request).start_bot_simulation(
        auction_id=auction_id,
        num_bots=cfg.num_bots,
        rounds=cfg.rounds,
        delay_ms=cfg.delay_ms,
    )
    if not started:
        raise HTTPException(status_code=400, detail="Auction not found or already closed")
    return {"auction_id": auction_id, "simulation_started": True}


@router.websocket("/ws/auctions")
async def ws_lobby(websocket: WebSocket) -> None:
    """WebSocket stream for all live auction updates."""
    hub = _get_ws_hub(websocket)
    service = _get_ws_service(websocket)
    await hub.connect(websocket, auction_id=None)
    try:
        auctions = await service.list_auctions()
        await websocket.send_json(
            {
                "type": "snapshot",
                "auctions": [a.model_dump(mode="json") for a in auctions],
                "server_time_ms": now_ms(),
            }
        )
        while True:
            msg = await websocket.receive_text()
            if msg == "ping":
                await websocket.send_json({"type": "pong", "server_time_ms": now_ms()})
    except WebSocketDisconnect:
        await hub.disconnect(websocket, auction_id=None)


@router.websocket("/ws/auctions/{auction_id}")
async def ws_auction_room(websocket: WebSocket, auction_id: str) -> None:
    """WebSocket stream for a single auction room (also accepts bid JSON frames)."""
    hub = _get_ws_hub(websocket)
    service = _get_ws_service(websocket)
    await hub.connect(websocket, auction_id=auction_id)
    try:
        auction = await service.get_auction(auction_id)
        if auction is None:
            await websocket.send_json({"type": "error", "detail": "Auction not found"})
            await websocket.close(code=4404)
            return

        await websocket.send_json(
            {
                "type": "snapshot",
                "auction": auction.model_dump(mode="json"),
                "server_time_ms": now_ms(),
            }
        )
        while True:
            data = await websocket.receive_json()
            if data.get("type") == "ping":
                await websocket.send_json({"type": "pong", "server_time_ms": now_ms()})
            elif data.get("type") == "place_bid":
                bid_res = await service.place_bid(
                    auction_id,
                    BidCreate(
                        bidder_id=str(data.get("bidder_id", "")),
                        amount_cents=int(data.get("amount_cents", 0)),
                        idempotency_key=data.get("idempotency_key"),
                    ),
                )
                await websocket.send_json(
                    {
                        "type": "bid_ack",
                        "result": bid_res.model_dump(mode="json"),
                    }
                )
    except WebSocketDisconnect:
        await hub.disconnect(websocket, auction_id=auction_id)
