"""Health & readiness endpoints."""

from __future__ import annotations

import time

from fastapi import APIRouter, Request

router = APIRouter(tags=["Health"])


@router.get("/health", summary="Liveness check")
async def health(request: Request) -> dict:
    return {
        "status": "ok",
        "service": request.app.state.settings.app_name,
        "timestamp": time.time(),
    }


@router.get("/ready", summary="Readiness & runtime subsystems check")
async def ready(request: Request) -> dict:
    state = request.app.state
    return {
        "status": "ready",
        "queue_depth": state.dispatch_queue.size(),
        "eval_hooks_enabled": state.settings.enable_eval_hooks,
        "redis_connected": state.redis_client is not None,
        "batching_enabled": state.settings.batching_enabled,
        "surge_enabled": state.settings.surge_enabled,
        "rate_limit_enabled": state.settings.rate_limit_enabled,
    }

