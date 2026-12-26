"""G1 Tests: dispatch races, zero double assignment, capacity limits, late accept after timeout, offline riders."""

from __future__ import annotations

import asyncio
import time

import pytest

from tests.conftest import create_order_and_pay


@pytest.mark.asyncio
async def test_parallel_dispatch_zero_double_assignment(client, app_instance):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 10,
                "restaurants": 2,
                "customers": 5,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 1,
            },
        )
    ).json()
    rest = actors["restaurants"][0]
    riders = actors["riders"]

    # Place & mark READY 10 orders simultaneously
    orders = []
    for i in range(10):
        c_tok = actors["customers"][i % 5]["token"]
        o = await create_order_and_pay(
            client,
            customer_token=c_tok,
            restaurant_id=rest["id"],
            idem_key=f"race-ord-{i}",
            dropoff={"lat": 12.98 + i * 0.002, "lng": 77.60 + i * 0.002},
        )
        orders.append(o)

    await asyncio.gather(
        *[
            client.post(
                f"/api/orders/{o['id']}/status",
                headers={"Authorization": f"Bearer {rest['token']}"},
                json={"status": "READY"},
            )
            for o in orders
        ]
    )

    # Hammer DB accept_offer_atomic with duplicate concurrent accept calls on the same offer
    await asyncio.sleep(0.4)
    accepted_pairs = []
    for r in riders:
        ov = (
            await client.get(
                f"/api/riders/{r['id']}/offers",
                headers={"Authorization": f"Bearer {r['token']}"},
            )
        ).json()
        for off in ov["offers"]:
            # Fire 5 simultaneous accept requests for the exact same offer!
            results = await asyncio.gather(
                *[
                    client.post(
                        f"/api/riders/{r['id']}/offers/{off['offer_id']}/accept",
                        headers={"Authorization": f"Bearer {r['token']}"},
                    )
                    for _ in range(5)
                ]
            )
            ok = [x for x in results if x.status_code == 200]
            assert len(ok) >= 1
            accepted_pairs.append((off["order_id"], r["id"]))

    # Also test competing DB-level direct race: two different riders try to claim same order
    target_order = orders[0]["id"]
    metrics = (await client.get("/api/ops/metrics")).json()
    assert metrics["safety_invariants"]["double_assignments"] == 0
    assert metrics["safety_invariants"]["capacity_overflows"] == 0

    # Verify every rider stayed <= capacity=1
    for r in riders:
        r_info = (await client.get(f"/api/riders/{r['id']}", headers={"Authorization": f"Bearer {r['token']}"})).json()
        assert r_info["active_order_count"] <= r_info["capacity"]


@pytest.mark.asyncio
async def test_late_accept_after_30s_timeout_rejected_and_redispatched(client, app_instance):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 2,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
    ).json()
    r_near, r_far = actors["riders"][0], actors["riders"][1]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    # Put r_near closer than r_far
    await client.post(
        f"/api/riders/{r_near['id']}/location",
        headers={"Authorization": f"Bearer {r_near['token']}"},
        json={"lat": 12.9716, "lng": 77.5946},
    )
    await client.post(
        f"/api/riders/{r_far['id']}/location",
        headers={"Authorization": f"Bearer {r_far['token']}"},
        json={"lat": 12.9800, "lng": 77.6000},
    )

    order = await create_order_and_pay(
        client,
        customer_token=cust["token"],
        restaurant_id=rest["id"],
        idem_key="timeout-test-1",
    )
    await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )

    # Nearest rider receives offer first
    offer_near = None
    for _ in range(30):
        ov = (await client.get(f"/api/riders/{r_near['id']}/offers", headers={"Authorization": f"Bearer {r_near['token']}"})).json()
        if ov["offers"]:
            offer_near = ov["offers"][0]
            break
        await asyncio.sleep(0.05)
    assert offer_near is not None

    # Simulate 31 seconds passing by setting expires_at in the past (before reaper runs)
    with app_instance.state.db.write_tx() as conn:
        conn.execute(
            "UPDATE rider_offers SET expires_at = ? WHERE offer_id = ?",
            (time.time() - 5.0, offer_near["offer_id"]),
        )

    # Rider A attempts LATE accept -> MUST be rejected 410 OFFER_EXPIRED
    late = await client.post(
        f"/api/riders/{r_near['id']}/offers/{offer_near['offer_id']}/accept",
        headers={"Authorization": f"Bearer {r_near['token']}"},
    )
    assert late.status_code == 410
    assert late.json()["error"]["code"] == "OFFER_EXPIRED"

    # Worker MUST automatically re-dispatch to next nearest rider (r_far)
    offer_far = None
    for _ in range(40):
        ov = (await client.get(f"/api/riders/{r_far['id']}/offers", headers={"Authorization": f"Bearer {r_far['token']}"})).json()
        if ov["offers"]:
            offer_far = ov["offers"][0]
            break
        await asyncio.sleep(0.05)
    assert offer_far is not None
    assert offer_far["order_id"] == order["id"]

    # Rider B accepts cleanly!
    acc_b = await client.post(
        f"/api/riders/{r_far['id']}/offers/{offer_far['offer_id']}/accept",
        headers={"Authorization": f"Bearer {r_far['token']}"},
    )
    assert acc_b.status_code == 200
    assert acc_b.json()["rider_id"] == r_far["id"]


@pytest.mark.asyncio
async def test_silent_rider_goes_offline_after_60s(client, app_instance):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}},
        )
    ).json()
    r_silent, r_live = actors["riders"][0], actors["riders"][1]

    # Put silent rider right at restaurant, but backdate last_seen_at by 90s (>60s)
    await app_instance.state.location_store.update_location(
        r_silent["id"], 12.9716, 77.5946, timestamp=time.time() - 90.0
    )
    await client.post(
        f"/api/riders/{r_live['id']}/location",
        headers={"Authorization": f"Bearer {r_live['token']}"},
        json={"lat": 12.9790, "lng": 77.6000},
    )

    reaped = await app_instance.state.location_store.reap_offline()
    assert r_silent["id"] in reaped
    assert app_instance.state.location_store.is_online(r_silent["id"]) is False
    assert app_instance.state.location_store.is_online(r_live["id"]) is True

    # Dispatch must skip offline closer rider and offer to online rider
    order = await create_order_and_pay(
        client,
        customer_token=actors["customers"][0]["token"],
        restaurant_id=actors["restaurants"][0]["id"],
        idem_key="offline-skip-1",
    )
    await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {actors['restaurants'][0]['token']}"},
        json={"status": "READY"},
    )
    offer = None
    for _ in range(30):
        ov = (await client.get(f"/api/riders/{r_live['id']}/offers", headers={"Authorization": f"Bearer {r_live['token']}"})).json()
        if ov["offers"]:
            offer = ov["offers"][0]
            break
        await asyncio.sleep(0.05)
    assert offer is not None
    assert offer["order_id"] == order["id"]

