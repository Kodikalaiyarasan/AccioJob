"""Tests for M2 (Order state machine, payment gate, cancellation rules, idempotent creation)."""

from __future__ import annotations

import asyncio

import pytest

from tests.conftest import create_order_and_pay


@pytest.mark.asyncio
async def test_idempotent_order_creation(client):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    c_tok = actors["customers"][0]["token"]
    rest_id = actors["restaurants"][0]["id"]
    payload = {"restaurant_id": rest_id, "items": [{"name": "Biryani", "qty": 2, "price": 250.0}]}

    # Missing Idempotency-Key rejected
    miss = await client.post("/api/orders", headers={"Authorization": f"Bearer {c_tok}"}, json=payload)
    assert miss.status_code == 400
    assert miss.json()["error"]["code"] == "MISSING_IDEMPOTENCY_KEY"

    # First call creates order
    r1 = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {c_tok}", "Idempotency-Key": "idem-abc-1"},
        json=payload,
    )
    assert r1.status_code == 201
    o1 = r1.json()
    assert {"id", "status", "total"}.issubset(o1.keys())
    assert o1["status"] == "PLACED"

    # Replay with same key + same payload returns EXACT same order id
    r2 = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {c_tok}", "Idempotency-Key": "idem-abc-1"},
        json=payload,
    )
    assert r2.status_code == 200
    assert r2.headers.get("Idempotent-Replay") == "true"
    assert r2.json()["id"] == o1["id"]

    # Reuse same key with DIFFERENT payload rejected 409
    r3 = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {c_tok}", "Idempotency-Key": "idem-abc-1"},
        json={"restaurant_id": rest_id, "items": [{"name": "Soup", "qty": 1, "price": 99.0}]},
    )
    assert r3.status_code == 409
    assert r3.json()["error"]["code"] == "IDEMPOTENCY_KEY_REUSED"


@pytest.mark.asyncio
async def test_state_machine_illegal_transitions_and_payment_gate(client):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    c_tok = actors["customers"][0]["token"]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    # Create UNPAID order
    ord_res = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {c_tok}", "Idempotency-Key": "fsm-1"},
        json={"restaurant_id": rest["id"], "items": [{"name": "Paneer", "qty": 1, "price": 300.0}]},
    )
    oid = ord_res.json()["id"]

    # Restaurant cannot skip PLACED -> READY
    skip = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )
    assert skip.status_code == 409
    assert skip.json()["error"]["code"] == "INVALID_TRANSITION"

    # Restaurant cannot ACCEPT before payment succeeds (M6)
    unpaid_accept = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "ACCEPTED"},
    )
    assert unpaid_accept.status_code == 409
    assert unpaid_accept.json()["error"]["code"] == "PAYMENT_REQUIRED"

    # Pay via helper on a fresh order -> transitions PLACED -> ACCEPTED
    paid_order = await create_order_and_pay(
        client,
        customer_token=c_tok,
        restaurant_id=rest["id"],
        idem_key="fsm-paid-1",
    )
    poid = paid_order["id"]

    fetched = (await client.get(f"/api/orders/{poid}", headers={"Authorization": f"Bearer {c_tok}"})).json()
    assert fetched["status"] == "ACCEPTED"
    assert fetched["payment_status"] == "PAID"

    # ACCEPTED -> READY
    ready = await client.post(
        f"/api/orders/{poid}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )
    assert ready.status_code == 200
    assert ready.json()["status"] == "READY"
    assert ready.json()["dispatch_enqueued"] is True

    # Wait for async dispatch offer & accept
    offer = None
    for _ in range(30):
        ov = (await client.get(f"/api/riders/{rider['id']}/offers", headers={"Authorization": f"Bearer {rider['token']}"})).json()
        if ov["offers"]:
            offer = ov["offers"][0]
            break
        await asyncio.sleep(0.05)
    assert offer is not None
    acc = await client.post(
        f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert acc.status_code == 200

    # Customer cannot cancel once READY/PICKED_UP
    pu = await client.post(
        f"/api/orders/{poid}/status",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"status": "PICKED_UP"},
    )
    assert pu.status_code == 200

    cancel_late = await client.post(
        f"/api/orders/{poid}/status",
        headers={"Authorization": f"Bearer {c_tok}"},
        json={"status": "CANCELLED"},
    )
    assert cancel_late.status_code == 409
    assert cancel_late.json()["error"]["code"] == "INVALID_TRANSITION"

    # PICKED_UP -> DELIVERED
    deliv = await client.post(
        f"/api/orders/{poid}/status",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"status": "DELIVERED"},
    )
    assert deliv.status_code == 200
    assert deliv.json()["status"] == "DELIVERED"

    # Terminal DELIVERED cannot revert to PLACED
    rev = await client.post(
        f"/api/orders/{poid}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )
    assert rev.status_code == 409
    assert rev.json()["error"]["code"] == "INVALID_TRANSITION"

