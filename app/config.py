"""Application configuration loaded from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _bool_env(name: str, default: bool) -> bool:
    val = os.getenv(name)
    if val is None:
        return default
    return val.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    app_name: str = "Tomato Delivery Backend"
    database_path: str = os.getenv("DATABASE_PATH", "tomato.db")
    redis_url: str | None = os.getenv("REDIS_URL") or None

    # Auth
    jwt_secret: str = os.getenv("JWT_SECRET", "tomato_dev_jwt_secret_change_me")
    jwt_ttl_seconds: int = int(os.getenv("JWT_TTL_SECONDS", "86400"))

    # Eval test hooks (must be enabled via env flag on deployment)
    enable_eval_hooks: bool = _bool_env("ENABLE_EVAL_HOOKS", True)

    # Payments webhook
    payment_webhook_secret: str = os.getenv(
        "PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test"
    )
    webhook_tolerance_seconds: int = int(os.getenv("WEBHOOK_TOLERANCE_SECONDS", "300"))

    # Rider location & dispatch
    rider_offline_seconds: float = float(os.getenv("RIDER_OFFLINE_SECONDS", "60"))
    dispatch_radius_km: float = float(os.getenv("DISPATCH_RADIUS_KM", "8.0"))
    offer_timeout_seconds: float = float(os.getenv("OFFER_TIMEOUT_SECONDS", "30.0"))
    dispatch_poll_interval_seconds: float = float(
        os.getenv("DISPATCH_POLL_INTERVAL_SECONDS", "0.25")
    )
    default_rider_speed_kmh: float = float(os.getenv("DEFAULT_RIDER_SPEED_KMH", "24.0"))

    # Bonus: Route batching
    enable_route_batching: bool = _bool_env("ENABLE_ROUTE_BATCHING", True)
    batch_pickup_radius_km: float = float(os.getenv("BATCH_PICKUP_RADIUS_KM", "1.5"))
    batch_dropoff_detour_km: float = float(os.getenv("BATCH_DROPOFF_DETOUR_KM", "3.0"))

    # Bonus: Rate limiting
    enable_rate_limit: bool = _bool_env("ENABLE_RATE_LIMIT", True)
    rate_limit_requests: int = int(os.getenv("RATE_LIMIT_REQUESTS", "600"))
    rate_limit_window_seconds: int = int(os.getenv("RATE_LIMIT_WINDOW_SECONDS", "60"))

    # AI Support (optional LLM key; falls back to deterministic grounded tool-calling)
    gemini_api_key: str | None = os.getenv("GEMINI_API_KEY") or None
    gemini_model: str = os.getenv("GEMINI_MODEL", "gemini-2.0-flash")


def get_settings() -> Settings:
    return Settings(
        database_path=os.getenv("DATABASE_PATH", "tomato.db"),
        redis_url=os.getenv("REDIS_URL") or None,
        jwt_secret=os.getenv("JWT_SECRET", "tomato_dev_jwt_secret_change_me"),
        jwt_ttl_seconds=int(os.getenv("JWT_TTL_SECONDS", "86400")),
        enable_eval_hooks=_bool_env("ENABLE_EVAL_HOOKS", True),
        payment_webhook_secret=os.getenv(
            "PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test"
        ),
        webhook_tolerance_seconds=int(os.getenv("WEBHOOK_TOLERANCE_SECONDS", "300")),
        rider_offline_seconds=float(os.getenv("RIDER_OFFLINE_SECONDS", "60")),
        dispatch_radius_km=float(os.getenv("DISPATCH_RADIUS_KM", "8.0")),
        offer_timeout_seconds=float(os.getenv("OFFER_TIMEOUT_SECONDS", "30.0")),
        dispatch_poll_interval_seconds=float(
            os.getenv("DISPATCH_POLL_INTERVAL_SECONDS", "0.25")
        ),
        default_rider_speed_kmh=float(os.getenv("DEFAULT_RIDER_SPEED_KMH", "24.0")),
        enable_route_batching=_bool_env("ENABLE_ROUTE_BATCHING", True),
        batch_pickup_radius_km=float(os.getenv("BATCH_PICKUP_RADIUS_KM", "1.5")),
        batch_dropoff_detour_km=float(os.getenv("BATCH_DROPOFF_DETOUR_KM", "3.0")),
        enable_rate_limit=_bool_env("ENABLE_RATE_LIMIT", True),
        rate_limit_requests=int(os.getenv("RATE_LIMIT_REQUESTS", "600")),
        rate_limit_window_seconds=int(os.getenv("RATE_LIMIT_WINDOW_SECONDS", "60")),
        gemini_api_key=os.getenv("GEMINI_API_KEY") or None,
        gemini_model=os.getenv("GEMINI_MODEL", "gemini-2.0-flash"),
    )
