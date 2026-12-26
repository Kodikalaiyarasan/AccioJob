"""Tests for M1 (Auth, roles, validation, consistent errors) and eval actor hook contract."""

from __future__ import annotations

import pytest


@pytest.mark.asyncio
async def test_eval_actors_exact_contract(client):
    res = await client.post(
        "/api/eval/actors",
        json={
            "riders": 3,
            "restaurants": 2,
            "customers": 2,
            "near": {"lat": 12.9716, "lng": 77.5946},
            "rider_capacity": 2,
        },
    )
    assert res.status_code == 200
    data = res.json()
    assert len(data["riders"]) == 3
    assert len(data["restaurants"]) == 2
    assert len(data["customers"]) == 2
    for r in data["riders"]:
        assert {"id", "token", "capacity"}.issubset(r.keys())
        assert r["capacity"] == 2
    for rst in data["restaurants"]:
        assert {"id", "token"}.issubset(rst.keys())
    for c in data["customers"]:
        assert {"id", "token"}.issubset(c.keys())


@pytest.mark.asyncio
async def test_register_login_and_role_enforcement(client):
    # Register customer & restaurant
    c_res = await client.post(
        "/api/auth/register",
        json={"email": "cust@test.io", "password": "Password123!", "name": "Cust", "role": "customer"},
    )
    assert c_res.status_code == 201
    c_token = c_res.json()["token"]

    r_res = await client.post(
        "/api/auth/register",
        json={"email": "rider@test.io", "password": "Password123!", "name": "Rider", "role": "rider", "capacity": 2},
    )
    assert r_res.status_code == 201
    rider_id = r_res.json()["user"]["id"]
    r_token = r_res.json()["token"]

    # Login succeeds
    l_res = await client.post("/api/auth/login", json={"email": "cust@test.io", "password": "Password123!"})
    assert l_res.status_code == 200
    assert l_res.json()["user"]["role"] == "customer"

    # Wrong password returns consistent error format
    bad = await client.post("/api/auth/login", json={"email": "cust@test.io", "password": "wrong"})
    assert bad.status_code == 401
    assert set(bad.json()["error"].keys()) == {"code", "message", "details", "request_id"}

    # Missing token returns 401 consistent error
    no_auth = await client.get("/api/orders")
    assert no_auth.status_code == 401
    assert no_auth.json()["error"]["code"] == "UNAUTHORIZED"

    # Customer cannot update rider location (RBAC 403)
    forbid = await client.post(
        f"/api/riders/{rider_id}/location",
        headers={"Authorization": f"Bearer {c_token}"},
        json={"lat": 12.97, "lng": 77.59},
    )
    assert forbid.status_code == 403
    assert forbid.json()["error"]["code"] == "FORBIDDEN"

    # Rider cannot create an order (RBAC 403)
    forbid_ord = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {r_token}", "Idempotency-Key": "k-1"},
        json={"restaurant_id": "rst_x", "items": [{"name": "Pizza", "qty": 1, "price": 100}]},
    )
    assert forbid_ord.status_code == 403
    assert forbid_ord.json()["error"]["code"] == "FORBIDDEN"

    # Validation error uses consistent envelope
    val = await client.post(
        f"/api/riders/{rider_id}/location",
        headers={"Authorization": f"Bearer {r_token}"},
        json={"lat": 999.0, "lng": 77.59},
    )
    assert val.status_code == 422
    assert val.json()["error"]["code"] == "VALIDATION_ERROR"

