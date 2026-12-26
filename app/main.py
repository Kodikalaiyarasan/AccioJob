"""FastAPI application factory, lifespan wiring, middleware (Request ID, CORS, Rate Limit), and UI."""

from __future__ import annotations

import logging
import os
import secrets
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse

from app import __version__
from app.ai_support import SupportAgent
from app.config import Settings, load_settings
from app.db import Database
from app.dispatch import DispatchWorker
from app.errors import error_payload, register_exception_handlers
from app.events import EventBus
from app.geo import SpatialLocationStore
from app.queue import DispatchQueue
from app.rate_limit import SlidingWindowRateLimiter
from app.routers import (
    auth_router,
    eval_router,
    health_router,
    orders_router,
    payments_router,
    riders_router,
    support_router,
)
from app.surge import SurgeEngine

logger = logging.getLogger("tomato.app")
STATIC_DIR = os.path.join(os.path.dirname(__file__), "static")


async def _connect_optional_redis(redis_url: str):
    if not redis_url:
        return None
    try:
        import redis.asyncio as aioredis

        client = aioredis.from_url(redis_url, decode_responses=True)
        await client.ping()
        logger.info("Connected to Redis at %s", redis_url)
        return client
    except Exception as exc:
        logger.warning("Redis unavailable (%s); falling back to high-speed in-memory engine", exc)
        return None


class RequestIDAndRateLimitMiddleware:
    """Zero-overhead pure ASGI middleware for X-Request-ID and sliding-window rate limiting."""

    def __init__(self, app, settings: Settings) -> None:
        self.app = app
        self.settings = settings

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        headers = {k.lower(): v for k, v in scope.get("headers", [])}
        raw_req_id = headers.get(b"x-request-id")
        req_id = raw_req_id.decode("latin1") if raw_req_id else f"req_{secrets.token_hex(6)}"
        scope.setdefault("state", {})["request_id"] = req_id

        path = scope.get("path", "")
        skip_rl = (
            not self.settings.rate_limit_enabled
            or path in {"/health", "/ready", "/docs", "/redoc", "/openapi.json", "/"}
            or path.startswith("/api/eval/")
            or path.startswith("/api/payments/webhook")
            or path.startswith("/api/ops/")
            or path.endswith("/track")
        )

        rl_headers: list[tuple[bytes, bytes]] = [(b"x-request-id", req_id.encode("latin1"))]
        fastapi_app = scope.get("app")
        if not skip_rl and fastapi_app is not None and hasattr(fastapi_app.state, "rate_limiter"):
            bucket_name, limit = _rate_limit_rule(path, self.settings)
            client = scope.get("client")
            client_ip = client[0] if client else "unknown"
            key = f"{bucket_name}:{client_ip}"
            res = await fastapi_app.state.rate_limiter.check(key, limit)
            rl_headers.extend(
                [
                    (b"x-ratelimit-limit", str(res.limit).encode("latin1")),
                    (b"x-ratelimit-remaining", str(res.remaining).encode("latin1")),
                    (b"x-ratelimit-reset", str(res.reset_at).encode("latin1")),
                ]
            )
            if not res.allowed:
                rl_headers.append((b"retry-after", str(res.retry_after).encode("latin1")))
                resp = JSONResponse(
                    status_code=429,
                    content=error_payload(
                        "RATE_LIMITED",
                        f"Rate limit exceeded for '{bucket_name}' ({limit}/min)",
                        req_id,
                        {"bucket": bucket_name, "limit_per_min": limit, "retry_after": res.retry_after},
                    ),
                )
                for hk, hv in rl_headers:
                    resp.headers[hk.decode("latin1")] = hv.decode("latin1")
                await resp(scope, receive, send)
                return

        async def send_wrapper(message):
            if message["type"] == "http.response.start":
                msg_headers = list(message.get("headers", []))
                msg_headers.extend(rl_headers)
                message["headers"] = msg_headers
            await send(message)

        await self.app(scope, receive, send_wrapper)


def _rate_limit_rule(path: str, settings: Settings) -> tuple[str, int]:
    if path.endswith("/location"):
        return "location", settings.rate_limit_location_per_min
    if path.startswith("/api/auth/"):
        return "auth", settings.rate_limit_auth_per_min
    if path.startswith("/api/support/"):
        return "support", settings.rate_limit_support_per_min
    if path.startswith("/api/orders"):
        return "orders", settings.rate_limit_orders_per_min
    return "default", settings.rate_limit_default_per_min


def create_app(custom_settings: Optional[Settings] = None) -> FastAPI:
    settings = custom_settings or load_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        redis_client = await _connect_optional_redis(settings.redis_url)
        db = Database(settings.database_path)
        location_store = SpatialLocationStore(
            offline_seconds=settings.rider_offline_seconds,
            redis_client=redis_client,
        )
        # Rehydrate rider locations persisted across restarts
        for row in db.list_riders():
            if row.get("lat") is not None and row.get("lng") is not None and row.get("last_seen_at") is not None:
                await location_store.update_location(
                    row["id"],
                    float(row["lat"]),
                    float(row["lng"]),
                    heading=float(row.get("heading") or 0.0),
                    speed_kmh=float(row.get("speed_kmh") or 24.0),
                    timestamp=float(row["last_seen_at"]),
                )

        event_bus = EventBus(redis_client=redis_client)
        dispatch_queue = DispatchQueue(redis_client=redis_client)
        surge = SurgeEngine(enabled=settings.surge_enabled)
        rate_limiter = SlidingWindowRateLimiter(window_seconds=60.0)
        support_agent = SupportAgent(db=db, location_store=location_store, settings=settings)
        worker = DispatchWorker(
            db=db,
            location_store=location_store,
            event_bus=event_bus,
            queue=dispatch_queue,
            surge=surge,
            settings=settings,
            num_workers=4,
        )

        app.state.settings = settings
        app.state.redis_client = redis_client
        app.state.db = db
        app.state.location_store = location_store
        app.state.event_bus = event_bus
        app.state.dispatch_queue = dispatch_queue
        app.state.surge = surge
        app.state.rate_limiter = rate_limiter
        app.state.support_agent = support_agent
        app.state.dispatch_worker = worker

        await worker.start()
        try:
            yield
        finally:
            await worker.stop()
            db.close()
            if redis_client is not None:
                await redis_client.aclose()

    app = FastAPI(
        title="Tomato Live API",
        version=__version__,
        description=(
            "High-concurrency order dispatch and live tracking backend engineered for 50,000+ orders/day.\n\n"
            "### Key Guarantees\n"
            "- **Zero double assignments** via SQL `BEGIN IMMEDIATE`, conditional UPDATEs, and partial unique indexes\n"
            "- **Strict capacity enforcement** (`active_order_count <= capacity` DB check + atomic reservation)\n"
            "- **Authoritative 30s offer timeout** with lazy expiry + immediate re-dispatch\n"
            "- **O(1) spatial grid location store** with 60s silent-rider offline detection & coalesced DB flushes\n"
            "- **HMAC-SHA256 payment webhook** verification with replay window & idempotency\n"
            "- **Grounded AI support** with transparent tool-call traces and ops delay classification\n"
            "- **Bonus**: 2-order route batching, dynamic surge zones, and sliding-window rate limiting"
        ),
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
        lifespan=lifespan,
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    app.add_middleware(RequestIDAndRateLimitMiddleware, settings=settings)

    register_exception_handlers(app)

    app.include_router(health_router.router)
    app.include_router(auth_router.router)
    app.include_router(orders_router.router)
    app.include_router(riders_router.router)
    app.include_router(payments_router.router)
    app.include_router(support_router.router)
    app.include_router(eval_router.router)

    @app.get("/", include_in_schema=False)
    async def command_center():
        index_path = os.path.join(STATIC_DIR, "index.html")
        if os.path.exists(index_path):
            return FileResponse(index_path, media_type="text/html")
        return {"service": settings.app_name, "docs": "/docs", "health": "/health"}

    return app


app = create_app()

