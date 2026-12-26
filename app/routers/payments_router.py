"""Signed payment webhook receiver (HMAC-SHA256, replay-window check, idempotent processing)."""

from __future__ import annotations

import hashlib
import hmac
import json
import time

from fastapi import APIRouter, Request

from app.errors import AppError
from app.geo import estimate_order_eta
from app.schemas import ErrorResponse

router = APIRouter(prefix="/api/payments", tags=["Payments"])


def _parse_signature_header(header_value: str) -> tuple[int, str]:
    """Parse X-Signature header of format: t=<unix seconds>,v1=<hex hmac>."""
    if not header_value:
        raise AppError(401, "MISSING_SIGNATURE", "Missing X-Signature header")
    parts: dict[str, str] = {}
    for chunk in header_value.split(","):
        if "=" not in chunk:
            continue
        k, v = chunk.split("=", 1)
        parts[k.strip()] = v.strip()
    t_str = parts.get("t")
    v1 = parts.get("v1")
    if not t_str or not v1:
        raise AppError(
            401,
            "MALFORMED_SIGNATURE",
            "X-Signature header must be formatted as t=<unix_seconds>,v1=<hex_hmac_sha256>",
        )
    try:
        ts = int(t_str)
    except ValueError as exc:
        raise AppError(401, "MALFORMED_SIGNATURE", "Signature timestamp 't' must be unix integer seconds") from exc
    return ts, v1.lower()


def verify_webhook_signature(
    *,
    raw_body: bytes,
    signature_header: str,
    secret: str,
    tolerance_seconds: int = 300,
    now: float | None = None,
) -> int:
    ts, provided_v1 = _parse_signature_header(signature_header)
    current = now if now is not None else time.time()
    age = abs(current - ts)
    if age > tolerance_seconds:
        raise AppError(
            401,
            "WEBHOOK_TIMESTAMP_EXPIRED",
            "Webhook signature timestamp is outside the allowed replay window",
            {"tolerance_seconds": tolerance_seconds, "delta_seconds": round(age, 1)},
        )
    signing_payload = f"{ts}.".encode("utf-8") + raw_body
    expected_v1 = hmac.new(secret.encode("utf-8"), signing_payload, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected_v1, provided_v1):
        raise AppError(401, "INVALID_SIGNATURE", "Webhook HMAC-SHA256 signature verification failed")
    return ts


@router.post(
    "/webhook",
    summary="Process signed payment provider webhook (idempotent)",
    responses={400: {"model": ErrorResponse}, 401: {"model": ErrorResponse}, 404: {"model": ErrorResponse}},
)
async def payment_webhook(request: Request) -> dict:
    settings = request.app.state.settings
    db = request.app.state.db
    event_bus = request.app.state.event_bus

    raw_body = await request.body()
    sig_header = request.headers.get("X-Signature", "")
    verify_webhook_signature(
        raw_body=raw_body,
        signature_header=sig_header,
        secret=settings.payment_webhook_secret,
        tolerance_seconds=settings.webhook_tolerance_seconds,
    )

    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except Exception as exc:
        raise AppError(400, "INVALID_JSON", "Webhook body must be valid JSON") from exc

    if not isinstance(payload, dict):
        raise AppError(400, "INVALID_PAYLOAD", "Webhook body must be a JSON object")

    event_id = payload.get("id")
    event_type = payload.get("type")
    data = payload.get("data") or {}
    order_id = data.get("order_id")
    amount = data.get("amount")

    if not event_id or not event_type or not order_id or amount is None:
        raise AppError(
            422,
            "VALIDATION_ERROR",
            "Webhook payload requires id, type, data.order_id, and data.amount",
        )

    try:
        amount_float = float(amount)
    except (TypeError, ValueError) as exc:
        raise AppError(422, "VALIDATION_ERROR", "data.amount must be a numeric value") from exc

    payload_hash = hashlib.sha256(raw_body).hexdigest()
    outcome, order, err_msg = db.process_payment_webhook_atomic(
        event_id=str(event_id),
        event_type=str(event_type),
        order_id=str(order_id),
        amount=amount_float,
        payload_hash=payload_hash,
    )

    if outcome == "ORDER_NOT_FOUND":
        raise AppError(404, "ORDER_NOT_FOUND", err_msg or "Order not found")
    if outcome == "AMOUNT_MISMATCH":
        raise AppError(400, "AMOUNT_MISMATCH", err_msg or "Payment amount mismatch")

    if outcome == "PROCESSED" and order is not None:
        eta_sec, _, rem_km = estimate_order_eta(
            status=order["status"],
            pickup_lat=order["pickup_lat"],
            pickup_lng=order["pickup_lng"],
            dropoff_lat=order["dropoff_lat"],
            dropoff_lng=order["dropoff_lng"],
            speed_kmh=settings.avg_rider_speed_kmh,
            pickup_handoff_seconds=settings.pickup_handoff_seconds,
            prep_time_estimate_seconds=settings.prep_time_estimate_seconds,
        )
        if eta_sec is not None:
            db.update_order_eta(order["id"], eta_sec)
            order["eta_seconds"] = eta_sec
        await event_bus.publish_order_event(
            order["id"],
            "payment_processed",
            {
                "event_id": str(event_id),
                "payment_event_type": str(event_type),
                "status": order["status"],
                "payment_status": order["payment_status"],
                "amount": amount_float,
                "eta_seconds": eta_sec,
                "remaining_km": rem_km,
            },
        )

    return {
        "received": True,
        "idempotent_duplicate": outcome == "DUPLICATE",
        "event_id": str(event_id),
        "order_id": str(order_id),
        "order_status": order["status"] if order else None,
        "payment_status": order["payment_status"] if order else None,
    }

