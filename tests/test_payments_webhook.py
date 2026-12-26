"""Tests for M6 (Signed payment webhook: forged, tampered, replayed, duplicate, amount mismatch)."""

from __future__ import annotations

import json
import time

import pytest

from tests.conftest import sign_webhook


@pytest.mark.asyncio
async def test_payment_webhook_security_and_idempotency(client):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    c_tok = actors["customers"][0]["token"]
    rest_id = actors["restaurants"][0]["id"]

    order = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {c_tok}", "Idempotency-Key": "pay-sec-1"},
            json={"restaurant_id": rest_id, "items": [{"name": "Burger", "qty": 1, "price": 200.0}]},
        )
    ).json()
    raw = json.dumps(
        {"id": "evt_sec_1", "type": "payment.succeeded", "data": {"order_id": order["id"], "amount": order["total"]}}
    ).encode("utf-8")

    # 1. Missing signature rejected
    r_miss = await client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json"})
    assert r_miss.status_code == 401
    assert r_miss.json()["error"]["code"] == "MISSING_SIGNATURE"

    # 2. Forged signature (wrong secret) rejected
    r_forge = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": sign_webhook(raw, secret="wrong_secret")},
    )
    assert r_forge.status_code == 401
    assert r_forge.json()["error"]["code"] == "INVALID_SIGNATURE"

    # 3. Tampered body rejected
    tampered = json.dumps(
        {"id": "evt_sec_1", "type": "payment.succeeded", "data": {"order_id": order["id"], "amount": 1.0}}
    ).encode("utf-8")
    r_tamper = await client.post(
        "/api/payments/webhook",
        content=tampered,
        headers={"Content-Type": "application/json", "X-Signature": sign_webhook(raw)},
    )
    assert r_tamper.status_code == 401
    assert r_tamper.json()["error"]["code"] == "INVALID_SIGNATURE"

    # 4. Replayed old timestamp (>300s) rejected
    old_ts = int(time.time()) - 900
    r_old = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": sign_webhook(raw, timestamp=old_ts)},
    )
    assert r_old.status_code == 401
    assert r_old.json()["error"]["code"] == "WEBHOOK_TIMESTAMP_EXPIRED"

    # 5. Amount mismatch rejected even with valid signature
    bad_amt = json.dumps(
        {"id": "evt_amt_bad", "type": "payment.succeeded", "data": {"order_id": order["id"], "amount": 5.0}}
    ).encode("utf-8")
    r_amt = await client.post(
        "/api/payments/webhook",
        content=bad_amt,
        headers={"Content-Type": "application/json", "X-Signature": sign_webhook(bad_amt)},
    )
    assert r_amt.status_code == 400
    assert r_amt.json()["error"]["code"] == "AMOUNT_MISMATCH"

    # 6. Valid webhook processes and auto-accepts order
    r_ok = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": sign_webhook(raw)},
    )
    assert r_ok.status_code == 200
    assert r_ok.json()["idempotent_duplicate"] is False
    assert r_ok.json()["order_status"] == "ACCEPTED"
    assert r_ok.json()["payment_status"] == "PAID"

    # 7. Duplicate event ID is processed idempotently (no double side-effect)
    r_dup = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": sign_webhook(raw)},
    )
    assert r_dup.status_code == 200
    assert r_dup.json()["idempotent_duplicate"] is True

