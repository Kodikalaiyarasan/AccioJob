"""Automated evaluation test hook router (gated by ENABLE_EVAL_HOOKS env flag)."""

from __future__ import annotations

import random

from fastapi import APIRouter, Request

from app.auth import create_access_token, hash_password
from app.db import new_id
from app.errors import AppError
from app.schemas import EvalActorsRequest

router = APIRouter(prefix="/api/eval", tags=["Evaluation Hooks"])


@router.post(
    "/actors",
    summary="Provision test riders, restaurants, and customers (env-flagged)",
)
async def create_eval_actors(payload: EvalActorsRequest, request: Request) -> dict:
    settings = request.app.state.settings
    if not settings.enable_eval_hooks:
        raise AppError(
            403,
            "EVAL_HOOKS_DISABLED",
            "Evaluation actor hook is disabled. Set ENABLE_EVAL_HOOKS=true to enable.",
        )

    db = request.app.state.db
    loc_store = request.app.state.location_store
    base_lat = payload.near.lat
    base_lng = payload.near.lng
    rng = random.Random()
    # Precompute one dummy hash once for fast bulk actor creation (100+ actors in ms!)
    dummy_hash = hash_password("eval-actor-pass")

    riders_out = []
    for i in range(payload.riders):
        rid = new_id("rid", 10)
        lat = base_lat + rng.uniform(-0.004, 0.004)
        lng = base_lng + rng.uniform(-0.004, 0.004)
        db.create_user(
            user_id=rid,
            role="rider",
            email=f"{rid}@eval.tomato.live",
            name=f"Eval Rider {i + 1}",
            password_hash=dummy_hash,
        )
        db.upsert_rider(
            rider_id=rid,
            name=f"Eval Rider {i + 1}",
            capacity=payload.rider_capacity,
            lat=lat,
            lng=lng,
            online=True,
        )
        await loc_store.update_location(rid, lat, lng)
        token = create_access_token(
            subject=rid,
            role="rider",
            secret=settings.jwt_secret,
            expire_minutes=settings.jwt_expire_minutes,
            extra={"name": f"Eval Rider {i + 1}"},
        )
        riders_out.append({"id": rid, "token": token, "capacity": payload.rider_capacity})

    restaurants_out = []
    for i in range(payload.restaurants):
        rst_id = new_id("rst", 10)
        lat = base_lat + (0.0 if i == 0 else rng.uniform(-0.003, 0.003))
        lng = base_lng + (0.0 if i == 0 else rng.uniform(-0.003, 0.003))
        db.create_user(
            user_id=rst_id,
            role="restaurant",
            email=f"{rst_id}@eval.tomato.live",
            name=f"Eval Kitchen {i + 1}",
            password_hash=dummy_hash,
        )
        db.upsert_restaurant(
            restaurant_id=rst_id,
            name=f"Eval Kitchen {i + 1}",
            lat=lat,
            lng=lng,
        )
        token = create_access_token(
            subject=rst_id,
            role="restaurant",
            secret=settings.jwt_secret,
            expire_minutes=settings.jwt_expire_minutes,
            extra={"name": f"Eval Kitchen {i + 1}"},
        )
        restaurants_out.append({"id": rst_id, "token": token})

    customers_out = []
    for i in range(payload.customers):
        cus_id = new_id("cus", 10)
        db.create_user(
            user_id=cus_id,
            role="customer",
            email=f"{cus_id}@eval.tomato.live",
            name=f"Eval Customer {i + 1}",
            password_hash=dummy_hash,
        )
        token = create_access_token(
            subject=cus_id,
            role="customer",
            secret=settings.jwt_secret,
            expire_minutes=settings.jwt_expire_minutes,
            extra={"name": f"Eval Customer {i + 1}"},
        )
        customers_out.append({"id": cus_id, "token": token})

    return {
        "riders": riders_out,
        "restaurants": restaurants_out,
        "customers": customers_out,
    }

