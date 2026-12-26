"""Tests for Bonus features: 2-order route batching, surge-aware scoring, and sliding-window rate limiting."""

from __future__ import annotations

import asyncio

import httpx
import pytest

from app.config import Settings
from app.main import create_app
from app.surge import SurgeEngine
from tests.conftest import create_order_and_pay


@pytest.mark.asyncio
async def test_route_batching_two_orders_to_one_rider(client):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 1,
                "customers": 2,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
    ).json()
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    c1, c2 = actors["customers"][0], actors["customers"][1]

    # Order 1 & Order 2 from same restaurant going in the SAME direction
    o1 = await create_order_and_pay(
        client,
        customer_token=c1["token"],
        restaurant_id=rest["id"],
        idem_key="batch-1",
        dropoff={"lat": 12.9850, "lng": 77.6050},
    )
    o2 = await create_order_and_pay(
        client,
        customer_token=c2["token"],
        restaurant_id=rest["id"],
        idem_key="batch-2",
        dropoff={"lat": 12.9865, "lng": 77.6062},
    )

    await client.post(
        f"/api/orders/{o1['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )
    off1 = None
    for _ in range(30):
        ov = (await client.get(f"/api/riders/{rider['id']}/offers", headers={"Authorization": f"Bearer {rider['token']}"})).json()
        if ov["offers"]:
            off1 = ov["offers"][0]
            break
        await asyncio.sleep(0.05)
    assert off1 is not None
    a1 = await client.post(
        f"/api/riders/{rider['id']}/offers/{off1['offer_id']}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert a1.status_code == 200
    assert a1.json()["rider_active_orders"] == 1

    # Now mark order 2 READY -> should batch onto SAME rider (capacity=2)!
    await client.post(
        f"/api/orders/{o2['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )
    off2 = None
    for _ in range(30):
        ov = (await client.get(f"/api/riders/{rider['id']}/offers", headers={"Authorization": f"Bearer {rider['token']}"})).json()
        if ov["offers"]:
            off2 = ov["offers"][0]
            break
        await asyncio.sleep(0.05)
    assert off2 is not None
    assert off2["order_id"] == o2["id"]
    assert off2["is_batched"] is True
    assert off2["batch_id"] is not None

    a2 = await client.post(
        f"/api/riders/{rider['id']}/offers/{off2['offer_id']}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert a2.status_code == 200
    assert a2.json()["rider_active_orders"] == 2
    assert a2.json()["is_batched"] is True


def test_surge_engine_scales_with_demand_supply():
    surge = SurgeEngine(enabled=True)
    m_norm, _, lvl_norm = surge.compute_multiplier(open_orders=2, available_riders=5)
    m_elev, _, lvl_elev = surge.compute_multiplier(open_orders=3, available_riders=2)
    m_crit, _, lvl_crit = surge.compute_multiplier(open_orders=12, available_riders=2)
    assert m_norm == 1.0 and lvl_norm == "NORMAL"
    assert 1.0 < m_elev < m_crit <= 2.5
    assert lvl_elev == "ELEVATED"
    assert lvl_crit == "CRITICAL"


@pytest.mark.asyncio
async def test_sliding_window_rate_limiter_enforced(tmp_path):
    settings = Settings(
        database_path=str(tmp_path / "rl_test.db"),
        rate_limit_enabled=True,
        rate_limit_auth_per_min=3,
        enable_eval_hooks=True,
    )
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
            statuses = []
            for _ in range(5):
                r = await c.post("/api/auth/login", json={"email": "x@y.io", "password": "bad"})
                statuses.append(r.status_code)
                assert "X-RateLimit-Limit" in r.headers
            assert statuses[:3] == [401, 401, 401]
            assert 429 in statuses[3:]

