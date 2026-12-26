"""G2 Load Simulator: Spawns 100 moving riders and 200-300 concurrent orders.

Drives the REAL Tomato Live HTTP API end-to-end:
  1. Provisions actors via POST /api/eval/actors
  2. Runs 100 rider agents sending GPS pings & polling/accepting offers
  3. Fires N orders (default 200, pass --orders 300 for eval stress test) with Idempotency-Key
  4. Signs real HMAC-SHA256 payment.succeeded webhooks
  5. Marks orders READY -> async dispatch -> rider accepts -> PICKED_UP -> DELIVERED
  6. Verifies ZERO double assignments & ZERO capacity overflows via GET /api/ops/metrics

Usage:
    python scripts/simulator.py --base-url http://127.0.0.1:8000 --orders 200 --riders 100
    python scripts/simulator.py --base-url http://127.0.0.1:8000 --orders 300 --riders 100
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import hmac
import json
import random
import time
from collections import Counter
from typing import Any

import httpx


def sign_webhook(secret: str, raw_body: bytes, ts: int | None = None) -> str:
    t = int(ts if ts is not None else time.time())
    sig = hmac.new(secret.encode("utf-8"), f"{t}.".encode("utf-8") + raw_body, hashlib.sha256).hexdigest()
    return f"t={t},v1={sig}"


async def run_simulation(
    *,
    base_url: str,
    num_orders: int,
    num_riders: int,
    num_restaurants: int,
    num_customers: int,
    rider_capacity: int,
    webhook_secret: str,
    concurrency: int,
) -> dict[str, Any]:
    start = time.perf_counter()
    center_lat, center_lng = 12.9716, 77.5946
    rng = random.Random(42)
    stats = Counter()
    order_latencies_ms: list[float] = []
    assigned_by_order: dict[str, set[str]] = {}
    rider_active: Counter[str] = Counter()
    max_rider_seen: dict[str, int] = {}

    limits = httpx.Limits(max_connections=120, max_keepalive_connections=60)
    async with httpx.AsyncClient(base_url=base_url, timeout=30.0, limits=limits) as client:
        # 1. Provision actors
        print(f"[1/4] Provisioning {num_riders} riders, {num_restaurants} restaurants, {num_customers} customers...")
        res = await client.post(
            "/api/eval/actors",
            json={
                "riders": num_riders,
                "restaurants": num_restaurants,
                "customers": num_customers,
                "near": {"lat": center_lat, "lng": center_lng},
                "rider_capacity": rider_capacity,
            },
        )
        res.raise_for_status()
        actors = res.json()
        riders = actors["riders"]
        restaurants = actors["restaurants"]
        customers = actors["customers"]

        rider_pos = {
            r["id"]: [
                center_lat + rng.uniform(-0.012, 0.012),
                center_lng + rng.uniform(-0.012, 0.012),
            ]
            for r in riders
        }

        stop_riders = asyncio.Event()

        async def rider_agent(rider: dict[str, Any]) -> None:
            rid = rider["id"]
            headers = {"Authorization": f"Bearer {rider['token']}"}
            while not stop_riders.is_set():
                # Move rider slightly around city
                pos = rider_pos[rid]
                pos[0] += rng.uniform(-0.001, 0.001)
                pos[1] += rng.uniform(-0.001, 0.001)
                try:
                    await client.post(
                        f"/api/riders/{rid}/location",
                        headers=headers,
                        json={"lat": pos[0], "lng": pos[1], "speed_kmh": 26.0},
                    )
                    stats["location_pings"] += 1

                    # Poll pending offers and accept
                    off_res = await client.get(f"/api/riders/{rid}/offers", headers=headers)
                    if off_res.status_code == 200:
                        for offer in off_res.json().get("offers", []):
                            oid = offer["order_id"]
                            offer_id = offer["offer_id"]
                            acc = await client.post(
                                f"/api/riders/{rid}/offers/{offer_id}/accept",
                                headers=headers,
                            )
                            if acc.status_code == 200:
                                body = acc.json()
                                stats["offers_accepted"] += 1
                                assigned_by_order.setdefault(oid, set()).add(rid)
                                cur_active = int(body.get("rider_active_orders") or 0)
                                max_rider_seen[rid] = max(max_rider_seen.get(rid, 0), cur_active)
                                # Complete order quickly so capacity cycles naturally
                                p_res = await client.post(
                                    f"/api/orders/{oid}/status",
                                    headers=headers,
                                    json={"status": "PICKED_UP"},
                                )
                                if p_res.status_code == 200:
                                    d_res = await client.post(
                                        f"/api/orders/{oid}/status",
                                        headers=headers,
                                        json={"status": "DELIVERED"},
                                    )
                                    if d_res.status_code == 200:
                                        stats["orders_delivered"] += 1
                            elif acc.status_code in (409, 410):
                                stats[f"offer_rejected_{acc.status_code}"] += 1
                except httpx.HTTPError:
                    stats["rider_http_errors"] += 1
                await asyncio.sleep(rng.uniform(0.15, 0.35))

        print(f"[2/4] Starting {num_riders} moving rider agents...")
        rider_tasks = [asyncio.create_task(rider_agent(r)) for r in riders]
        await asyncio.sleep(0.5)

        print(f"[3/4] Firing {num_orders} orders (concurrency={concurrency})...")
        sem = asyncio.Semaphore(concurrency)

        async def order_flow(idx: int) -> None:
            async with sem:
                cust = customers[idx % len(customers)]
                rest = restaurants[idx % len(restaurants)]
                c_headers = {
                    "Authorization": f"Bearer {cust['token']}",
                    "Idempotency-Key": f"sim-{int(start)}-{idx}",
                }
                r_headers = {"Authorization": f"Bearer {rest['token']}"}
                t0 = time.perf_counter()
                try:
                    # Place order
                    o_res = await client.post(
                        "/api/orders",
                        headers=c_headers,
                        json={
                            "restaurant_id": rest["id"],
                            "items": [{"name": "Tomato Special Bowl", "qty": 1, "price": 249.0}],
                            "dropoff": {
                                "lat": center_lat + rng.uniform(-0.015, 0.015),
                                "lng": center_lng + rng.uniform(-0.015, 0.015),
                            },
                        },
                    )
                    if o_res.status_code not in (200, 201):
                        stats["order_create_fail"] += 1
                        return
                    order = o_res.json()
                    oid = order["id"]
                    total = order["total"]
                    stats["orders_created"] += 1

                    # Signed payment webhook -> auto-accepts order
                    wh_payload = json.dumps(
                        {
                            "id": f"evt_sim_{int(start)}_{idx}",
                            "type": "payment.succeeded",
                            "data": {"order_id": oid, "amount": total},
                        }
                    ).encode("utf-8")
                    wh_sig = sign_webhook(webhook_secret, wh_payload)
                    w_res = await client.post(
                        "/api/payments/webhook",
                        content=wh_payload,
                        headers={"Content-Type": "application/json", "X-Signature": wh_sig},
                    )
                    if w_res.status_code == 200:
                        stats["payments_paid"] += 1
                    else:
                        stats["payments_failed"] += 1
                        return

                    # Mark READY -> triggers async dispatch queue
                    s_res = await client.post(
                        f"/api/orders/{oid}/status",
                        headers=r_headers,
                        json={"status": "READY"},
                    )
                    if s_res.status_code == 200:
                        stats["orders_ready"] += 1
                    order_latencies_ms.append((time.perf_counter() - t0) * 1000.0)
                except httpx.HTTPError:
                    stats["order_http_errors"] += 1

        await asyncio.gather(*(order_flow(i) for i in range(num_orders)))

        # Wait for riders to finish draining offers & deliveries
        print("[4/4] Draining active deliveries...")
        drain_deadline = time.time() + 45.0
        while time.time() < drain_deadline:
            if stats["orders_delivered"] >= stats["orders_ready"]:
                break
            await asyncio.sleep(0.5)

        stop_riders.set()
        await asyncio.gather(*rider_tasks, return_exceptions=True)

        metrics_res = await client.get("/api/ops/metrics")
        ops_metrics = metrics_res.json() if metrics_res.status_code == 200 else {}

    elapsed = time.perf_counter() - start
    client_double_assigns = sum(1 for s in assigned_by_order.values() if len(s) > 1)
    client_cap_overflows = sum(1 for cnt in max_rider_seen.values() if cnt > rider_capacity)
    order_latencies_ms.sort()
    p50 = order_latencies_ms[len(order_latencies_ms) // 2] if order_latencies_ms else 0.0
    p95 = order_latencies_ms[int(len(order_latencies_ms) * 0.95)] if order_latencies_ms else 0.0

    summary = {
        "elapsed_seconds": round(elapsed, 2),
        "orders_created": stats["orders_created"],
        "orders_delivered": stats["orders_delivered"],
        "offers_accepted": stats["offers_accepted"],
        "location_pings": stats["location_pings"],
        "order_flow_latency_ms": {"p50": round(p50, 1), "p95": round(p95, 1)},
        "client_double_assignments": client_double_assigns,
        "client_capacity_overflows": client_cap_overflows,
        "server_safety_invariants": ops_metrics.get("safety_invariants", {}),
        "server_dispatch_latency_ms": ops_metrics.get("dispatch_latency_ms", {}),
        "batching": ops_metrics.get("batching", {}),
    }
    print("\n=== SIMULATION SUMMARY ===")
    print(json.dumps(summary, indent=2))
    assert client_double_assigns == 0, f"DOUBLE ASSIGNMENT DETECTED: {client_double_assigns}"
    assert client_cap_overflows == 0, f"CAPACITY OVERFLOW DETECTED: {client_cap_overflows}"
    assert ops_metrics.get("safety_invariants", {}).get("double_assignments", 0) == 0
    assert ops_metrics.get("safety_invariants", {}).get("capacity_overflows", 0) == 0
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Tomato Live async load simulator")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--restaurants", type=int, default=10)
    parser.add_argument("--customers", type=int, default=40)
    parser.add_argument("--capacity", type=int, default=2)
    parser.add_argument("--secret", default="whsec_aiopen_r2_test")
    parser.add_argument("--concurrency", type=int, default=25)
    args = parser.parse_args()

    asyncio.run(
        run_simulation(
            base_url=args.base_url,
            num_orders=args.orders,
            num_riders=args.riders,
            num_restaurants=args.restaurants,
            num_customers=args.customers,
            rider_capacity=args.capacity,
            webhook_secret=args.secret,
            concurrency=args.concurrency,
        )
    )


if __name__ == "__main__":
    main()

