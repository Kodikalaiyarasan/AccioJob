"""Shared pytest fixtures spinning up isolated Tomato Live app instances with temp SQLite DBs."""

from __future__ import annotations

import hashlib
import hmac
import json
import sys
import time
from pathlib import Path
from typing import Any

import httpx
import pytest
import pytest_asyncio

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.config import Settings
from app.main import create_app


WEBHOOK_SECRET = "whsec_aiopen_r2_test"


def sign_webhook(raw_body: bytes, *, secret: str = WEBHOOK_SECRET, timestamp: int | None = None) -> str:
    ts = int(timestamp if timestamp is not None else time.time())
    mac = hmac.new(secret.encode("utf-8"), f"{ts}.".encode("utf-8") + raw_body, hashlib.sha256).hexdigest()
    return f"t={ts},v1={mac}"


@pytest.fixture
def test_settings(tmp_path: Path) -> Settings:
    return Settings(
        app_env="test",
        database_path=str(tmp_path / "tomato_test.db"),
        jwt_secret="test-jwt-secret-key-for-pytest",
        payment_webhook_secret=WEBHOOK_SECRET,
        webhook_tolerance_seconds=300,
        enable_eval_hooks=True,
        redis_url="",
        rider_offline_seconds=60.0,
        dispatch_offer_timeout_seconds=30.0,
        dispatch_sweep_interval_seconds=0.1,
        location_flush_interval_seconds=0.2,
        rate_limit_enabled=True,
        rate_limit_default_per_min=600,
        rate_limit_location_per_min=12000,
        rate_limit_orders_per_min=3000,
        rate_limit_auth_per_min=120,
        rate_limit_support_per_min=120,
        batching_enabled=True,
        surge_enabled=True,
    )


@pytest_asyncio.fixture
async def app_instance(test_settings: Settings):
    app = create_app(test_settings)
    async with app.router.lifespan_context(app):
        yield app


@pytest_asyncio.fixture
async def client(app_instance):
    transport = httpx.ASGITransport(app=app_instance)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
        yield c


async def create_order_and_pay(
    client: httpx.AsyncClient,
    *,
    customer_token: str,
    restaurant_id: str,
    idem_key: str,
    dropoff: dict[str, float] | None = None,
    price: float = 299.0,
    event_id: str | None = None,
) -> dict[str, Any]:
    body = {
        "restaurant_id": restaurant_id,
        "items": [{"name": "Masala Dosa", "qty": 1, "price": price}],
    }
    if dropoff is not None:
        body["dropoff"] = dropoff
    res = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {customer_token}", "Idempotency-Key": idem_key},
        json=body,
    )
    assert res.status_code in (200, 201), res.text
    order = res.json()

    wh_bytes = json.dumps(
        {
            "id": event_id or f"evt_{idem_key}",
            "type": "payment.succeeded",
            "data": {"order_id": order["id"], "amount": order["total"]},
        }
    ).encode("utf-8")
    wh_res = await client.post(
        "/api/payments/webhook",
        content=wh_bytes,
        headers={"Content-Type": "application/json", "X-Signature": sign_webhook(wh_bytes)},
    )
    assert wh_res.status_code == 200, wh_res.text
    return order

