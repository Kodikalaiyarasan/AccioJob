"""Tests for M5 (Live SSE tracking & dynamic ETA updates) and M7 (Grounded AI support + delay classifier)."""

from __future__ import annotations

import asyncio
import json

import pytest

from tests.conftest import create_order_and_pay


@pytest.mark.asyncio
async def test_sse_tracking_and_eta_updates(client, app_instance):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}},
        )
    ).json()
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    order = await create_order_and_pay(
        client,
        customer_token=cust["token"],
        restaurant_id=rest["id"],
        idem_key="sse-eta-1",
        dropoff={"lat": 12.9900, "lng": 77.6100},
    )
    oid = order["id"]

    # Mark READY & assign rider
    await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )
    offer = None
    for _ in range(30):
        ov = (await client.get(f"/api/riders/{rider['id']}/offers", headers={"Authorization": f"Bearer {rider['token']}"})).json()
        if ov["offers"]:
            offer = ov["offers"][0]
            break
        await asyncio.sleep(0.05)
    await client.post(
        f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"status": "PICKED_UP"},
    )

    # Check ETA shrinks as rider moves closer to dropoff
    await client.post(
        f"/api/riders/{rider['id']}/location",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"lat": 12.9716, "lng": 77.5946, "speed_kmh": 24.0},
    )
    far_eta = (await client.get(f"/api/orders/{oid}", headers={"Authorization": f"Bearer {cust['token']}"})).json()["eta_seconds"]

    await client.post(
        f"/api/riders/{rider['id']}/location",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"lat": 12.9880, "lng": 77.6080, "speed_kmh": 24.0},
    )
    near_eta = (await client.get(f"/api/orders/{oid}", headers={"Authorization": f"Bearer {cust['token']}"})).json()["eta_seconds"]
    assert near_eta < far_eta

    # Verify SSE endpoint emits valid snapshot event immediately
    async with client.stream(
        "GET",
        f"/api/orders/{oid}/track?max_events=1",
        headers={"Authorization": f"Bearer {cust['token']}"},
    ) as stream:
        assert stream.status_code == 200
        assert "text/event-stream" in stream.headers["content-type"]
        body = (await stream.aread()).decode("utf-8")
        assert "event: snapshot" in body
        data_line = next(line[6:] for line in body.splitlines() if line.startswith("data: "))
        snap = json.loads(data_line)
        assert snap["data"]["id"] == oid
        assert snap["data"]["status"] == "PICKED_UP"
        assert snap["data"]["eta_seconds"] == near_eta


@pytest.mark.asyncio
async def test_ai_support_grounded_tool_calls_and_delay_classifier(client):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}},
        )
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]

    # Unpaid order -> should diagnose AWAITING_PAYMENT
    unpaid = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "ai-unpaid-1"},
            json={"restaurant_id": rest["id"], "items": [{"name": "Idli", "qty": 2, "price": 80.0}]},
        )
    ).json()

    ask = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={"question": "Why is my order late?", "order_id": unpaid["id"]},
    )
    assert ask.status_code == 200
    body = ask.json()
    assert body["grounded"] is True
    assert body["order_status"] == "PLACED"
    assert "PLACED" in body["answer"]
    assert body["delay_classification"]["code"] == "AWAITING_PAYMENT"
    tool_names = [t["tool"] for t in body["tool_calls"]]
    assert "get_order_details" in tool_names
    assert "classify_delay_reason" in tool_names

    # Non-existent order -> never invents a status!
    missing = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={"question": "Where is my order ord_doesnotexist1?"},
    )
    assert missing.status_code == 200
    mbody = missing.json()
    assert mbody["order_status"] is None
    assert mbody["grounded"] is True
    assert mbody["delay_classification"]["code"] == "ORDER_NOT_FOUND"

    # Ops delay dashboard classifies all orders cleanly
    ops = (await client.get("/api/ops/delays")).json()
    assert ops["breakdown_by_reason"].get("AWAITING_PAYMENT", 0) >= 1

