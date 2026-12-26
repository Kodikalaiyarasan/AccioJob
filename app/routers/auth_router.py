"""Authentication endpoints (register, login, me) with JWT + PBKDF2 hashing."""

from __future__ import annotations

import sqlite3

from fastapi import APIRouter, Depends, Request

from app.auth import Actor, create_access_token, get_current_actor, hash_password, verify_password
from app.db import new_id
from app.errors import AppError
from app.schemas import ErrorResponse, LoginRequest, RegisterRequest

router = APIRouter(prefix="/api/auth", tags=["Auth"])

_ROLE_PREFIX = {
    "customer": "cus",
    "restaurant": "rst",
    "rider": "rid",
    "admin": "adm",
}


@router.post(
    "/register",
    status_code=201,
    summary="Register a new customer, restaurant, rider, or admin",
    responses={409: {"model": ErrorResponse}, 422: {"model": ErrorResponse}},
)
async def register(payload: RegisterRequest, request: Request) -> dict:
    db = request.app.state.db
    settings = request.app.state.settings
    user_id = new_id(_ROLE_PREFIX[payload.role], 10)
    try:
        user = db.create_user(
            user_id=user_id,
            role=payload.role,
            email=payload.email.lower().strip(),
            name=payload.name.strip(),
            password_hash=hash_password(payload.password),
        )
    except sqlite3.IntegrityError as exc:
        raise AppError(409, "EMAIL_EXISTS", f"Account with email '{payload.email}' already exists") from exc

    if payload.role == "restaurant":
        loc = payload.location
        db.upsert_restaurant(
            restaurant_id=user_id,
            name=user["name"],
            lat=loc.lat if loc else 12.9716,
            lng=loc.lng if loc else 77.5946,
        )
    elif payload.role == "rider":
        loc = payload.location
        db.upsert_rider(
            rider_id=user_id,
            name=user["name"],
            capacity=payload.capacity,
            lat=loc.lat if loc else None,
            lng=loc.lng if loc else None,
            online=bool(loc),
        )
        if loc:
            await request.app.state.location_store.update_location(user_id, loc.lat, loc.lng)

    token = create_access_token(
        subject=user_id,
        role=payload.role,
        secret=settings.jwt_secret,
        expire_minutes=settings.jwt_expire_minutes,
        extra={"email": user["email"], "name": user["name"]},
    )
    return {
        "user": user,
        "token": token,
        "token_type": "bearer",
    }


@router.post(
    "/login",
    summary="Sign in and receive a JWT access token",
    responses={401: {"model": ErrorResponse}},
)
async def login(payload: LoginRequest, request: Request) -> dict:
    db = request.app.state.db
    settings = request.app.state.settings
    user = db.get_user_by_email(payload.email.lower().strip())
    if not user or not verify_password(payload.password, user["password_hash"]):
        raise AppError(401, "INVALID_CREDENTIALS", "Invalid email or password")

    token = create_access_token(
        subject=user["id"],
        role=user["role"],
        secret=settings.jwt_secret,
        expire_minutes=settings.jwt_expire_minutes,
        extra={"email": user["email"], "name": user["name"]},
    )
    return {
        "user": {
            "id": user["id"],
            "role": user["role"],
            "email": user["email"],
            "name": user["name"],
        },
        "token": token,
        "token_type": "bearer",
    }


@router.get("/me", summary="Inspect the authenticated actor from JWT")
async def me(actor: Actor = Depends(get_current_actor)) -> dict:
    return {"id": actor.id, "role": actor.role, "email": actor.email, "name": actor.name}

