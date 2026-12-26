"""Rider endpoints: high-frequency location ingestion, offer listing, accept & decline."""

from __future__ import annotations

import time

from fastapi import APIRouter, Depends, Query, Request

from app.auth import Actor, get_current_actor, require_roles
from app.errors import AppError
from app.geo import estimate_order_eta
from app.schemas import ErrorResponse, RiderLocationRequest

router = APIRouter(prefix="/api/riders", tags=["Riders & Dispatch"])


def _check_rider_access(rider_id: str, actor: Actor) -> None:
    if actor.role == "admin":
        return
    if actor.role == "rider" and actor.id == rider_id:
        return
    raise AppError(403, "FORBIDDEN", "You can only access your own rider resource")


@router.get("/{rider_id}", summary="Get rider profile, capacity, and live location status")
async def get_rider(
    rider_id: str,
    request: Request,
    actor: Actor = Depends(get_current_actor),
) -> dict:
    _check_rider_access(rider_id, actor)
    state = request.app.state
    rider = state.db.get_rider(rider_id)
    if rider is None:
        raise AppError(404, "RIDER_NOT_FOUND", f"Rider '{rider_id}' not found")
    loc = state.location_store.get(rider_id)
    return {
        "id": rider["id"],
        "name": rider["name"],
        "capacity": rider["capacity"],
        "active_order_count": rider["active_order_count"],
        "available_slots": max(0, rider["capacity"] - rider["active_order_count"]),
        "online": bool(loc.online) if loc else False,
        "location": (
            {
                "lat": loc.lat,
                "lng": loc.lng,
                "heading": loc.heading,
                "speed_kmh": loc.speed_kmh,
                "last_seen_at": loc.last_seen_at,
                "age_seconds": round(max(0.0, time.time() - loc.last_seen_at), 2),
            }
            if loc
            else None
        ),
    }


@router.post(
    "/{rider_id}/location",
    summary="Ingest rider GPS ping (5s cadence; O(1) spatial grid write + live ETA fan-out)",
    responses={403: {"model": ErrorResponse}, 422: {"model": ErrorResponse}},
)
async def update_location(
    rider_id: str,
    payload: RiderLocationRequest,
    request: Request,
    actor: Actor = Depends(require_roles("rider", "admin")),
) -> dict:
    _check_rider_access(rider_id, actor)
    state = request.app.state
    settings = state.settings
    state.db.ensure_rider(rider_id)

    now = time.time()
    # Clamp future client timestamps to server clock so offline TTL cannot be spoofed
    ts = min(payload.timestamp, now) if payload.timestamp is not None else now

    rec = await state.location_store.update_location(
        rider_id,
        payload.lat,
        payload.lng,
        heading=payload.heading,
        speed_kmh=payload.speed_kmh,
        timestamp=ts,
    )

    # Broadcast live GPS + recalculated ETA to every active order carried by this rider.
    # Hot path optimization: ETA is computed in-memory and pushed over SSE immediately
    # without issuing a blocking SQL write on every 5s GPS ping (GET /api/orders/:id always
    # computes fresh ETA from SpatialLocationStore as well).
    active_orders = state.db.get_rider_active_orders(rider_id)
    for order in active_orders:
        eta_sec, to_pickup_km, rem_km = estimate_order_eta(
            status=order["status"],
            pickup_lat=order["pickup_lat"],
            pickup_lng=order["pickup_lng"],
            dropoff_lat=order["dropoff_lat"],
            dropoff_lng=order["dropoff_lng"],
            rider_lat=rec.lat,
            rider_lng=rec.lng,
            speed_kmh=payload.speed_kmh if payload.speed_kmh >= 5.0 else settings.avg_rider_speed_kmh,
            pickup_handoff_seconds=settings.pickup_handoff_seconds,
            prep_time_estimate_seconds=settings.prep_time_estimate_seconds,
        )
        await state.event_bus.publish_order_event(
            order["id"],
            "rider_location",
            {
                "rider_id": rider_id,
                "status": order["status"],
                "lat": rec.lat,
                "lng": rec.lng,
                "heading": rec.heading,
                "speed_kmh": rec.speed_kmh,
                "eta_seconds": eta_sec,
                "rider_to_pickup_km": to_pickup_km,
                "remaining_km": rem_km,
                "online": rec.online,
            },
        )

    await state.event_bus.publish_ops_event(
        "rider_moved",
        {
            "rider_id": rider_id,
            "lat": rec.lat,
            "lng": rec.lng,
            "online": rec.online,
            "active_orders": len(active_orders),
        },
    )

    return {
        "rider_id": rider_id,
        "lat": rec.lat,
        "lng": rec.lng,
        "online": rec.online,
        "last_seen_at": rec.last_seen_at,
        "tracked_orders": len(active_orders),
    }


@router.get(
    "/{rider_id}/offers",
    summary="List active pending dispatch offers for a rider",
)
async def list_rider_offers(
    rider_id: str,
    request: Request,
    include_history: bool = Query(default=False),
    actor: Actor = Depends(require_roles("rider", "admin")),
) -> dict:
    _check_rider_access(rider_id, actor)
    offers = request.app.state.db.get_rider_offers(rider_id, include_inactive=include_history)
    return {
        "offers": [
            {
                "offer_id": o["offer_id"],
                "order_id": o["order_id"],
                "status": o["status"],
                "distance_km": o["distance_km"],
                "expires_at": o["expires_at"],
                "is_batched": bool(o["is_batched"]),
                "batch_id": o["batch_id"],
                "surge_multiplier": o["surge_multiplier"],
                "fencing_token": o["fencing_token"],
            }
            for o in offers
        ]
    }


@router.post(
    "/{rider_id}/offers/{offer_id}/accept",
    summary="Atomically accept a dispatch offer (enforces timeout, capacity, and zero double assignment)",
    responses={403: {"model": ErrorResponse}, 404: {"model": ErrorResponse}, 409: {"model": ErrorResponse}, 410: {"model": ErrorResponse}},
)
async def accept_offer(
    rider_id: str,
    offer_id: str,
    request: Request,
    actor: Actor = Depends(require_roles("rider", "admin")),
) -> dict:
    _check_rider_access(rider_id, actor)
    state = request.app.state
    settings = state.settings
    worker = state.dispatch_worker

    outcome, order, offer, rider = state.db.accept_offer_atomic(
        rider_id=rider_id,
        offer_id=offer_id,
    )

    if outcome == "NOT_FOUND":
        raise AppError(404, "OFFER_NOT_FOUND", f"Offer '{offer_id}' not found")
    if outcome == "WRONG_RIDER":
        raise AppError(403, "FORBIDDEN", "This offer belongs to a different rider")
    if outcome == "EXPIRED":
        worker.stale_accept_rejections += 1
        # Immediately re-enqueue order so the next nearest rider gets offered without waiting
        if order and order["status"] == "READY" and order.get("assigned_rider_id") is None:
            await state.dispatch_queue.enqueue(
                order["id"],
                reason="late_accept_after_expiry",
                surge_multiplier=float(order.get("surge_multiplier", 1.0)),
                attempt=int(order.get("dispatch_attempts", 0)) + 1,
            )
        raise AppError(
            410,
            "OFFER_EXPIRED",
            "Offer acceptance window has expired; order is being offered to the next rider",
            {
                "offer_id": offer_id,
                "order_id": order["id"] if order else None,
                "expired_at": offer["expires_at"] if offer else None,
                "server_time": time.time(),
            },
        )
    if outcome == "DECLINED":
        raise AppError(409, "OFFER_DECLINED", "Offer was already declined")
    if outcome == "ORDER_ALREADY_ASSIGNED":
        worker.double_assignment_prevented += 1
        raise AppError(
            409,
            "ORDER_ALREADY_ASSIGNED",
            "Order has already been assigned to another rider",
            {"order_id": order["id"] if order else None, "assigned_rider_id": order.get("assigned_rider_id") if order else None},
        )
    if outcome == "RIDER_AT_CAPACITY":
        worker.capacity_rejections += 1
        raise AppError(
            409,
            "RIDER_AT_CAPACITY",
            "Rider is already carrying the maximum number of active orders",
            {
                "rider_id": rider_id,
                "active_order_count": rider["active_order_count"] if rider else None,
                "capacity": rider["capacity"] if rider else None,
            },
        )
    if outcome == "ORDER_NOT_READY":
        raise AppError(
            409,
            "ORDER_NOT_READY",
            "Order is no longer available for dispatch assignment",
            {"status": order["status"] if order else None},
        )

    # ACCEPTED or ALREADY_ACCEPTED (idempotent retry by winning rider)
    loc = state.location_store.get(rider_id)
    eta_sec, to_pickup_km, rem_km = estimate_order_eta(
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
    if eta_sec is not None:
        state.db.update_order_eta(order["id"], eta_sec)
        order["eta_seconds"] = eta_sec

    if outcome == "ACCEPTED":
        await state.event_bus.publish_order_event(
            order["id"],
            "rider_assigned",
            {
                "offer_id": offer_id,
                "rider_id": rider_id,
                "status": order["status"],
                "eta_seconds": eta_sec,
                "rider_to_pickup_km": to_pickup_km,
                "remaining_km": rem_km,
                "is_batched": bool(offer["is_batched"]),
                "batch_id": offer["batch_id"],
                "rider_location": {"lat": loc.lat, "lng": loc.lng} if loc else None,
                "active_order_count": rider["active_order_count"] if rider else None,
                "capacity": rider["capacity"] if rider else None,
            },
        )

    return {
        "accepted": True,
        "idempotent_replay": outcome == "ALREADY_ACCEPTED",
        "offer_id": offer_id,
        "order_id": order["id"],
        "rider_id": rider_id,
        "order_status": order["status"],
        "is_batched": bool(offer["is_batched"]),
        "batch_id": offer["batch_id"],
        "eta_seconds": eta_sec,
        "rider_active_orders": rider["active_order_count"] if rider else None,
        "rider_capacity": rider["capacity"] if rider else None,
        "order": order,
    }


@router.post(
    "/{rider_id}/offers/{offer_id}/decline",
    summary="Decline a pending dispatch offer and trigger immediate re-dispatch",
)
async def decline_offer(
    rider_id: str,
    offer_id: str,
    request: Request,
    actor: Actor = Depends(require_roles("rider", "admin")),
) -> dict:
    _check_rider_access(rider_id, actor)
    state = request.app.state
    outcome, offer = state.db.decline_offer_atomic(rider_id=rider_id, offer_id=offer_id)
    if outcome == "NOT_FOUND":
        raise AppError(404, "OFFER_NOT_FOUND", f"Offer '{offer_id}' not found")
    if outcome == "WRONG_RIDER":
        raise AppError(403, "FORBIDDEN", "This offer belongs to a different rider")
    if outcome != "DECLINED":
        raise AppError(409, "OFFER_NOT_PENDING", f"Cannot decline offer in status {outcome}")

    order = state.db.get_order(offer["order_id"])
    if order and order["status"] == "READY" and order.get("assigned_rider_id") is None:
        await state.event_bus.publish_order_event(
            order["id"],
            "offer_declined",
            {"offer_id": offer_id, "rider_id": rider_id, "status": order["status"]},
        )
        await state.dispatch_queue.enqueue(
            order["id"],
            reason="offer_declined",
            surge_multiplier=float(order.get("surge_multiplier", 1.0)),
            attempt=int(order.get("dispatch_attempts", 0)) + 1,
        )
    return {"declined": True, "offer_id": offer_id, "order_id": offer["order_id"]}

