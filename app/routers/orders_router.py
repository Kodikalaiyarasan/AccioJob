"""Orders API: idempotent creation, FSM transitions, live SSE & WebSocket tracking."""

from __future__ import annotations

import asyncio
import json
import time
from typing import Optional

from fastapi import APIRouter, Depends, Header, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, StreamingResponse

from app.auth import Actor, decode_access_token, get_current_actor, require_roles
from app.db import new_id
from app.errors import AppError
from app.geo import estimate_order_eta, haversine_km, zone_id_for
from app.schemas import CreateOrderRequest, ErrorResponse, OrderStatusUpdateRequest
from app.state_machine import normalize_status, validate_transition

router = APIRouter(tags=["Orders & Tracking"])


def _enrich_order(order: dict, request: Request, *, include_details: bool = False) -> dict:
    state = request.app.state
    settings = state.settings
    rider_id = order.get("assigned_rider_id")
    loc = state.location_store.get(rider_id) if rider_id else None
    eta_sec, to_pickup_km, remaining_km = estimate_order_eta(
        status=order["status"],
        pickup_lat=order["pickup_lat"],
        pickup_lng=order["pickup_lng"],
        dropoff_lat=order["dropoff_lat"],
        dropoff_lng=order["dropoff_lng"],
        rider_lat=loc.lat if loc else None,
        rider_lng=loc.lng if loc else None,
        speed_kmh=settings.avg_rider_speed_kmh,
        pickup_handoff_seconds=settings.pickup_handoff_seconds,
        prep_time_estimate_seconds=settings.prep_time_estimate_seconds,
    )
    out = dict(order)
    out["eta_seconds"] = eta_sec
    out["rider_to_pickup_km"] = to_pickup_km
    out["remaining_km"] = remaining_km
    out["rider_online"] = bool(loc.online) if loc else False
    out["rider_location"] = (
        {
            "lat": loc.lat,
            "lng": loc.lng,
            "heading": loc.heading,
            "speed_kmh": loc.speed_kmh,
            "last_seen_at": loc.last_seen_at,
        }
        if loc
        else None
    )
    if include_details:
        out["history"] = state.db.get_order_history(order["id"])
        out["offers"] = state.db.get_order_offers(order["id"])
        out["delay_classification"] = state.support_agent.tool_classify_delay_reason(order["id"])
    return out


def _authorize_order_view(order: dict, actor: Actor) -> None:
    if actor.role == "admin":
        return
    if actor.role == "customer" and order["customer_id"] == actor.id:
        return
    if actor.role == "restaurant" and order["restaurant_id"] == actor.id:
        return
    if actor.role == "rider" and order.get("assigned_rider_id") == actor.id:
        return
    raise AppError(403, "FORBIDDEN", "You do not have access to this order")


@router.post(
    "/api/orders",
    status_code=201,
    summary="Create a new order (idempotent via Idempotency-Key header)",
    responses={400: {"model": ErrorResponse}, 409: {"model": ErrorResponse}},
)
async def create_order(
    payload: CreateOrderRequest,
    request: Request,
    idempotency_key: Optional[str] = Header(default=None, alias="Idempotency-Key"),
    actor: Actor = Depends(require_roles("customer", "admin")),
):
    if not idempotency_key or not idempotency_key.strip():
        raise AppError(
            400,
            "MISSING_IDEMPOTENCY_KEY",
            "Idempotency-Key header is required when creating an order",
        )
    idem_key = idempotency_key.strip()
    state = request.app.state
    db = state.db
    settings = state.settings

    restaurant = db.get_restaurant(payload.restaurant_id)
    if payload.pickup is not None:
        pickup_lat, pickup_lng = payload.pickup.lat, payload.pickup.lng
    elif restaurant is not None:
        pickup_lat, pickup_lng = float(restaurant["lat"]), float(restaurant["lng"])
    else:
        raise AppError(
            404,
            "RESTAURANT_NOT_FOUND",
            f"Restaurant '{payload.restaurant_id}' does not exist",
        )

    if payload.dropoff is not None:
        dropoff_lat, dropoff_lng = payload.dropoff.lat, payload.dropoff.lng
    else:
        dropoff_lat, dropoff_lng = pickup_lat + 0.012, pickup_lng + 0.012

    items_list = [item.model_dump() for item in payload.items]
    subtotal = round(sum(item.qty * item.price for item in payload.items), 2)
    trip_km = haversine_km(pickup_lat, pickup_lng, dropoff_lat, dropoff_lng)
    base_delivery_fee = round(25.0 + 8.0 * trip_km, 2)

    surge_info = state.surge.evaluate_zone(pickup_lat, pickup_lng, db, state.location_store)
    surge_mult = surge_info.multiplier if settings.surge_enabled else 1.0
    delivery_fee = round(base_delivery_fee * surge_mult, 2)
    total = round(subtotal + delivery_fee, 2)

    eta_sec, _, _ = estimate_order_eta(
        status="PLACED",
        pickup_lat=pickup_lat,
        pickup_lng=pickup_lng,
        dropoff_lat=dropoff_lat,
        dropoff_lng=dropoff_lng,
        speed_kmh=settings.avg_rider_speed_kmh,
        pickup_handoff_seconds=settings.pickup_handoff_seconds,
        prep_time_estimate_seconds=settings.prep_time_estimate_seconds,
    )

    fingerprint = {
        "restaurant_id": payload.restaurant_id,
        "items": items_list,
        "pickup": [round(pickup_lat, 6), round(pickup_lng, 6)],
        "dropoff": [round(dropoff_lat, 6), round(dropoff_lng, 6)],
        "currency": payload.currency,
        "notes": payload.notes,
    }
    order_data = {
        "id": new_id("ord", 12),
        "customer_id": actor.id,
        "restaurant_id": payload.restaurant_id,
        "items": items_list,
        "subtotal": subtotal,
        "delivery_fee": delivery_fee,
        "surge_multiplier": surge_mult,
        "total": total,
        "currency": payload.currency,
        "pickup_lat": pickup_lat,
        "pickup_lng": pickup_lng,
        "dropoff_lat": dropoff_lat,
        "dropoff_lng": dropoff_lng,
        "zone_id": zone_id_for(pickup_lat, pickup_lng),
        "eta_seconds": eta_sec,
        "notes": payload.notes,
    }

    order, replayed, key_conflict = db.create_order_idempotent(
        scope=actor.id,
        idempotency_key=idem_key,
        request_fingerprint=fingerprint,
        order_data=order_data,
    )
    if key_conflict:
        raise AppError(
            409,
            "IDEMPOTENCY_KEY_REUSED",
            "Idempotency-Key was already used with a different order payload",
        )

    enriched = _enrich_order(order, request)
    if replayed:
        return JSONResponse(
            status_code=200,
            content=enriched,
            headers={"Idempotent-Replay": "true"},
        )

    await state.event_bus.publish_order_event(
        order["id"],
        "order_status",
        {
            "status": order["status"],
            "payment_status": order["payment_status"],
            "total": order["total"],
            "surge_multiplier": order["surge_multiplier"],
            "eta_seconds": enriched["eta_seconds"],
            "pickup_location": order["pickup_location"],
            "dropoff_location": order["dropoff_location"],
        },
    )
    return enriched


@router.get("/api/orders", summary="List orders scoped to the authenticated actor")
async def list_orders(
    request: Request,
    status: Optional[str] = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    actor: Actor = Depends(get_current_actor),
) -> dict:
    db = request.app.state.db
    kwargs: dict = {"status": status, "limit": limit}
    if actor.role == "customer":
        kwargs["customer_id"] = actor.id
    elif actor.role == "restaurant":
        kwargs["restaurant_id"] = actor.id
    elif actor.role == "rider":
        kwargs["rider_id"] = actor.id
    orders = db.list_orders(**kwargs)
    return {"orders": [_enrich_order(o, request) for o in orders], "count": len(orders)}


@router.get(
    "/api/orders/{order_id}",
    summary="Get order details, live rider location, ETA, history, and delay diagnosis",
    responses={403: {"model": ErrorResponse}, 404: {"model": ErrorResponse}},
)
async def get_order(
    order_id: str,
    request: Request,
    actor: Actor = Depends(get_current_actor),
) -> dict:
    order = request.app.state.db.get_order(order_id)
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")
    _authorize_order_view(order, actor)
    return _enrich_order(order, request, include_details=True)


@router.post(
    "/api/orders/{order_id}/status",
    summary="Transition order state (strict FSM + payment gate; READY enqueues async dispatch)",
    responses={403: {"model": ErrorResponse}, 404: {"model": ErrorResponse}, 409: {"model": ErrorResponse}},
)
async def update_order_status(
    order_id: str,
    payload: OrderStatusUpdateRequest,
    request: Request,
    actor: Actor = Depends(get_current_actor),
) -> dict:
    state = request.app.state
    db = state.db
    settings = state.settings
    target_status = normalize_status(payload.status)

    order = db.get_order(order_id)
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")

    validate_transition(
        current_status=order["status"],
        target_status=target_status,
        actor_role=actor.role,
        actor_id=actor.id,
        payment_status=order["payment_status"],
        customer_id=order["customer_id"],
        restaurant_id=order["restaurant_id"],
        assigned_rider_id=order.get("assigned_rider_id"),
        require_payment_for_accept=True,
    )

    rider_id = order.get("assigned_rider_id")
    loc = state.location_store.get(rider_id) if rider_id else None
    eta_sec, _, rem_km = estimate_order_eta(
        status=target_status,
        pickup_lat=order["pickup_lat"],
        pickup_lng=order["pickup_lng"],
        dropoff_lat=order["dropoff_lat"],
        dropoff_lng=order["dropoff_lng"],
        rider_lat=loc.lat if loc else None,
        rider_lng=loc.lng if loc else None,
        speed_kmh=settings.avg_rider_speed_kmh,
        pickup_handoff_seconds=settings.pickup_handoff_seconds,
        prep_time_estimate_seconds=settings.prep_time_estimate_seconds,
    )

    updated = db.transition_order_status(
        order_id=order_id,
        expected_status=order["status"],
        new_status=target_status,
        actor_id=actor.id,
        actor_role=actor.role,
        reason=payload.reason or f"Status transitioned to {target_status}",
        eta_seconds=eta_sec,
    )
    if updated is None:
        raise AppError(409, "CONCURRENT_MODIFICATION", "Order status changed concurrently; please retry")

    await state.event_bus.publish_order_event(
        order_id,
        "order_status",
        {
            "from_status": order["status"],
            "status": updated["status"],
            "payment_status": updated["payment_status"],
            "rider_id": updated.get("assigned_rider_id"),
            "eta_seconds": eta_sec,
            "remaining_km": rem_km,
            "reason": payload.reason,
        },
    )

    # M4: Dispatch NEVER runs inside the HTTP request; enqueue asynchronously when READY
    dispatch_enqueued = False
    if target_status == "READY" and updated.get("assigned_rider_id") is None:
        dispatch_enqueued = await state.dispatch_queue.enqueue(
            order_id,
            reason="order_ready",
            surge_multiplier=float(updated.get("surge_multiplier", 1.0)),
            attempt=1,
        )

    enriched = _enrich_order(updated, request)
    enriched["dispatch_enqueued"] = dispatch_enqueued
    return enriched


@router.get(
    "/api/orders/{order_id}/track",
    summary="Real-time SSE stream for order status, rider GPS updates, and live ETA",
)
async def track_order_sse(
    order_id: str,
    request: Request,
    max_events: Optional[int] = Query(
        default=None,
        ge=1,
        le=500,
        description="Optional cap to close stream cleanly after N events (useful for scripts)",
    ),
    actor: Actor = Depends(get_current_actor),
):
    state = request.app.state
    order = state.db.get_order(order_id)
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")
    _authorize_order_view(order, actor)

    q, _history = state.event_bus.subscribe_order(order_id)

    async def event_generator():
        sent = 0
        try:
            snap = _enrich_order(state.db.get_order(order_id) or order, request)
            snapshot_payload = {
                "type": "snapshot",
                "order_id": order_id,
                "timestamp": time.time(),
                "data": {
                    "id": snap["id"],
                    "status": snap["status"],
                    "total": snap["total"],
                    "payment_status": snap["payment_status"],
                    "rider_id": snap.get("assigned_rider_id"),
                    "rider_location": snap["rider_location"],
                    "rider_online": snap["rider_online"],
                    "eta_seconds": snap["eta_seconds"],
                    "remaining_km": snap["remaining_km"],
                    "surge_multiplier": snap["surge_multiplier"],
                    "batch_id": snap.get("batch_id"),
                },
            }
            yield f"event: snapshot\ndata: {json.dumps(snapshot_payload)}\n\n"
            sent += 1
            if max_events and sent >= max_events:
                return

            while True:
                if await request.is_disconnected():
                    break
                try:
                    ev = await asyncio.wait_for(q.get(), timeout=15.0)
                    yield f"id: {ev['id']}\nevent: {ev['type']}\ndata: {json.dumps(ev)}\n\n"
                    sent += 1
                    if max_events and sent >= max_events:
                        return
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            state.event_bus.unsubscribe_order(order_id, q)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.websocket("/ws/orders/{order_id}/track")
async def track_order_ws(websocket: WebSocket, order_id: str, token: Optional[str] = None):
    """WebSocket alternative to SSE tracking. Authenticate via ?token=<jwt> or Authorization header."""
    state = websocket.app.state
    auth_token = token
    if not auth_token:
        auth_header = websocket.headers.get("authorization", "")
        if auth_header.lower().startswith("bearer "):
            auth_token = auth_header[7:].strip()
    if not auth_token:
        await websocket.close(code=4401, reason="Missing JWT token")
        return

    try:
        payload = decode_access_token(auth_token, state.settings.jwt_secret)
        actor = Actor(id=str(payload["sub"]), role=str(payload["role"]))
    except AppError:
        await websocket.close(code=4401, reason="Invalid or expired JWT token")
        return

    order = state.db.get_order(order_id)
    if order is None:
        await websocket.close(code=4404, reason="Order not found")
        return
    try:
        _authorize_order_view(order, actor)
    except AppError:
        await websocket.close(code=4403, reason="Forbidden")
        return

    await websocket.accept()
    q, _ = state.event_bus.subscribe_order(order_id)
    try:
        rider_id = order.get("assigned_rider_id")
        loc = state.location_store.get(rider_id) if rider_id else None
        eta_sec, _, rem_km = estimate_order_eta(
            status=order["status"],
            pickup_lat=order["pickup_lat"],
            pickup_lng=order["pickup_lng"],
            dropoff_lat=order["dropoff_lat"],
            dropoff_lng=order["dropoff_lng"],
            rider_lat=loc.lat if loc else None,
            rider_lng=loc.lng if loc else None,
            speed_kmh=state.settings.avg_rider_speed_kmh,
            pickup_handoff_seconds=state.settings.pickup_handoff_seconds,
            prep_time_estimate_seconds=state.settings.prep_time_estimate_seconds,
        )
        await websocket.send_json(
            {
                "type": "snapshot",
                "order_id": order_id,
                "timestamp": time.time(),
                "data": {
                    "id": order["id"],
                    "status": order["status"],
                    "rider_id": rider_id,
                    "rider_location": {"lat": loc.lat, "lng": loc.lng} if loc else None,
                    "eta_seconds": eta_sec,
                    "remaining_km": rem_km,
                },
            }
        )
        while True:
            try:
                ev = await asyncio.wait_for(q.get(), timeout=15.0)
                await websocket.send_json(ev)
            except asyncio.TimeoutError:
                await websocket.send_json({"type": "ping", "timestamp": time.time()})
    except WebSocketDisconnect:
        pass
    finally:
        state.event_bus.unsubscribe_order(order_id, q)

