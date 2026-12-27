"""Application configuration loaded from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return int(raw)


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return float(raw)


@dataclass
class Settings:
    app_name: str = field(default_factory=lambda: os.getenv("APP_NAME", "Tomato Live"))
    app_env: str = field(default_factory=lambda: os.getenv("APP_ENV", "development"))
    port: int = field(default_factory=lambda: _env_int("PORT", 6067))

    # Auth
    jwt_secret: str = field(
        default_factory=lambda: os.getenv(
            "JWT_SECRET", "tomato-live-dev-jwt-secret-key-2026-change-me"
        )
    )
    jwt_expire_minutes: int = field(default_factory=lambda: _env_int("JWT_EXPIRE_MINUTES", 1440))

    # Payments webhook
    payment_webhook_secret: str = field(
        default_factory=lambda: os.getenv("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test")
    )
    webhook_tolerance_seconds: int = field(
        default_factory=lambda: _env_int("WEBHOOK_TOLERANCE_SECONDS", 300)
    )

    # Automated eval hooks
    enable_eval_hooks: bool = field(default_factory=lambda: _env_bool("ENABLE_EVAL_HOOKS", True))

    # Storage
    database_path: str = field(
        default_factory=lambda: os.getenv("DATABASE_PATH", "./data/tomato_live.db")
    )
    redis_url: str = field(default_factory=lambda: os.getenv("REDIS_URL", ""))

    # Location store & offline detection
    rider_offline_seconds: float = field(
        default_factory=lambda: _env_float("RIDER_OFFLINE_SECONDS", 60.0)
    )
    location_flush_interval_seconds: float = field(
        default_factory=lambda: _env_float("LOCATION_FLUSH_INTERVAL_SECONDS", 1.0)
    )

    # Dispatch worker
    dispatch_offer_timeout_seconds: float = field(
        default_factory=lambda: _env_float("DISPATCH_OFFER_TIMEOUT_SECONDS", 30.0)
    )
    dispatch_initial_radius_km: float = field(
        default_factory=lambda: _env_float("DISPATCH_INITIAL_RADIUS_KM", 5.0)
    )
    dispatch_max_radius_km: float = field(
        default_factory=lambda: _env_float("DISPATCH_MAX_RADIUS_KM", 15.0)
    )
    dispatch_retry_delay_seconds: float = field(
        default_factory=lambda: _env_float("DISPATCH_RETRY_DELAY_SECONDS", 1.0)
    )
    dispatch_sweep_interval_seconds: float = field(
        default_factory=lambda: _env_float("DISPATCH_SWEEP_INTERVAL_SECONDS", 0.5)
    )
    dispatch_max_attempts: int = field(
        default_factory=lambda: _env_int("DISPATCH_MAX_ATTEMPTS", 25)
    )

    # ETA model
    avg_rider_speed_kmh: float = field(default_factory=lambda: _env_float("AVG_RIDER_SPEED_KMH", 24.0))
    pickup_handoff_seconds: int = field(default_factory=lambda: _env_int("PICKUP_HANDOFF_SECONDS", 120))
    prep_time_estimate_seconds: int = field(
        default_factory=lambda: _env_int("PREP_TIME_ESTIMATE_SECONDS", 420)
    )

    # Bonus: Batching
    batching_enabled: bool = field(default_factory=lambda: _env_bool("BATCHING_ENABLED", True))
    batch_max_pickup_detour_km: float = field(
        default_factory=lambda: _env_float("BATCH_MAX_PICKUP_DETOUR_KM", 1.5)
    )
    batch_max_dropoff_detour_km: float = field(
        default_factory=lambda: _env_float("BATCH_MAX_DROPOFF_DETOUR_KM", 2.5)
    )
    batch_min_direction_cosine: float = field(
        default_factory=lambda: _env_float("BATCH_MIN_DIRECTION_COSINE", 0.25)
    )

    # Bonus: Surge pricing & priority
    surge_enabled: bool = field(default_factory=lambda: _env_bool("SURGE_ENABLED", True))

    # Bonus: Rate limiting
    rate_limit_enabled: bool = field(default_factory=lambda: _env_bool("RATE_LIMIT_ENABLED", True))
    rate_limit_default_per_min: int = field(
        default_factory=lambda: _env_int("RATE_LIMIT_DEFAULT_PER_MIN", 600)
    )
    rate_limit_location_per_min: int = field(
        default_factory=lambda: _env_int("RATE_LIMIT_LOCATION_PER_MIN", 12000)
    )
    rate_limit_orders_per_min: int = field(
        default_factory=lambda: _env_int("RATE_LIMIT_ORDERS_PER_MIN", 3000)
    )
    rate_limit_auth_per_min: int = field(
        default_factory=lambda: _env_int("RATE_LIMIT_AUTH_PER_MIN", 120)
    )
    rate_limit_support_per_min: int = field(
        default_factory=lambda: _env_int("RATE_LIMIT_SUPPORT_PER_MIN", 120)
    )

    # Optional AI Support LLM providers
    gemini_api_key: str = field(default_factory=lambda: os.getenv("GEMINI_API_KEY", ""))
    openai_api_key: str = field(default_factory=lambda: os.getenv("OPENAI_API_KEY", ""))
    llm_model: str = field(default_factory=lambda: os.getenv("LLM_MODEL", ""))


def load_settings() -> Settings:
    return Settings()

