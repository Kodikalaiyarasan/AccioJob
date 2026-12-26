"""AI support & Ops Command Center analytics routers."""

from __future__ import annotations

import asyncio
import json
import time

from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import StreamingResponse

from app.ai_support import TOOL_DEFINITIONS
from app.auth import Actor, get_current_actor
from app.schemas import SupportAskRequest

router = APIRouter(tags=["AI Support & Ops"])


@router.post(
    "/api/support/ask",
    summary="Grounded AI support agent using real order tool calls + delay classifier",
)
async def support_ask(
    payload: SupportAskRequest,
    request: Request,
    actor: Actor = Depends(get_current_actor),
) -> dict:
    agent = request.app.state.support_agent
    return await agent.ask(
        question=payload.question,
        order_id=payload.order_id,
        actor_id=actor.id,
        actor_role=actor.role,
    )


@router.get("/api/support/tools", summary="List read-only tools available to the AI support agent")
async def list_support_tools() -> dict:
    return {"tools": TOOL_DEFINITIONS}


@router.get("/api/ops/delays", summary="Classify delay reasons across recent orders for Ops")
async def ops_delays(
    request: Request,
    limit: int = Query(default=100, ge=1, le=300),
) -> dict:
    return request.app.state.support_agent.classify_all_delays(limit=limit)


@router.get("/api/ops/surge", summary="Live city-cell surge multipliers and supply/demand ratios")
async def ops_surge(request: Request) -> dict:
    state = request.app.state
    zones = state.surge.snapshot_zones(state.db, state.location_store)
    return {"surge_enabled": state.settings.surge_enabled, "zones": zones}


@router.get("/api/ops/metrics", summary="Dispatch safety invariants, latency percentiles, and throughput metrics")
async def ops_metrics(request: Request) -> dict:
    state = request.app.state
    db_metrics = state.db.get_integrity_and_metrics()
    worker = state.dispatch_worker
    loc_store = state.location_store
    riders_snap = loc_store.snapshot_all()
    online_count = sum(1 for r in riders_snap if r["online"])

    return {
        **db_metrics,
        "queue": {
            "depth": state.dispatch_queue.size(),
            "total_enqueued": state.dispatch_queue.total_enqueued,
            "total_dequeued": state.dispatch_queue.total_dequeued,
        },
        "worker": {
            "offers_created": worker.offers_created,
            "offers_expired": worker.offers_expired,
            "batched_offers_created": worker.batched_offers_created,
            "stale_accept_rejections": worker.stale_accept_rejections,
            "double_assignment_prevented": worker.double_assignment_prevented,
            "capacity_rejections": worker.capacity_rejections,
        },
        "location_store": {
            "tracked_riders": len(riders_snap),
            "online_riders": online_count,
            "offline_riders": len(riders_snap) - online_count,
            "total_writes": loc_store.total_writes,
            "total_flushes": loc_store.total_flushes,
            "total_reaped_offline": loc_store.total_reaped,
        },
        "realtime": {
            "active_subscribers": state.event_bus.active_subscriber_count(),
            "events_published": state.event_bus.total_published,
        },
        "rate_limiter": {
            "enabled": state.settings.rate_limit_enabled,
            "total_blocked": state.rate_limiter.total_blocked,
        },
    }


@router.get("/api/ops/state", summary="Combined snapshot for the Tomato Live Command Center UI")
async def ops_state(request: Request) -> dict:
    state = request.app.state
    riders_db = {r["id"]: r for r in state.db.list_riders()}
    riders_live = state.location_store.snapshot_all()
    riders = []
    for r in riders_live:
        row = riders_db.get(r["rider_id"], {})
        riders.append(
            {
                **r,
                "name": row.get("name", r["rider_id"]),
                "capacity": row.get("capacity", 2),
                "active_order_count": row.get("active_order_count", 0),
            }
        )
    orders = state.db.list_orders(limit=80)
    restaurants = state.db.list_restaurants()
    metrics = await ops_metrics(request)
    surge = state.surge.snapshot_zones(state.db, state.location_store)
    delays = state.support_agent.classify_all_delays(limit=80)
    return {
        "timestamp": time.time(),
        "riders": riders,
        "restaurants": restaurants,
        "orders": orders,
        "metrics": metrics,
        "surge_zones": surge,
        "delays": delays,
    }


@router.get("/api/ops/stream", summary="Live SSE stream powering the Ops Command Center")
async def ops_stream(request: Request):
    state = request.app.state
    q = state.event_bus.subscribe_ops()

    async def gen():
        try:
            yield f"event: ready\ndata: {json.dumps({'connected': True, 'timestamp': time.time()})}\n\n"
            while True:
                if await request.is_disconnected():
                    break
                try:
                    ev = await asyncio.wait_for(q.get(), timeout=15.0)
                    yield f"id: {ev['id']}\nevent: {ev['type']}\ndata: {json.dumps(ev)}\n\n"
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            state.event_bus.unsubscribe_ops(q)

    return StreamingResponse(
        gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
    )

