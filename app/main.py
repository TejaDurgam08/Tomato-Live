"""FastAPI application entrypoint and lifecycle management."""

from __future__ import annotations

from contextlib import asynccontextmanager

from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse

from app.config import Settings, get_settings
from app.db import Database
from app.dispatch import DispatchEngine
from app.errors import register_exception_handlers
from app.geo import LocationStore
from app.ratelimit import RateLimitMiddleware
from app.realtime import RealtimeBroker
from app.routes import eval_hooks, orders, payments, riders, support
from app.support import SupportAgent


def create_app(settings: Settings | None = None) -> FastAPI:
    cfg = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        db = Database(cfg.database_path)
        location_store = LocationStore(
            offline_seconds=cfg.rider_offline_seconds,
            redis_url=cfg.redis_url,
        )
        broker = RealtimeBroker()
        dispatch = DispatchEngine(
            db=db,
            location_store=location_store,
            broker=broker,
            settings=cfg,
        )
        support_agent = SupportAgent(
            db=db,
            location_store=location_store,
            settings=cfg,
        )

        app.state.settings = cfg
        app.state.db = db
        app.state.location_store = location_store
        app.state.broker = broker
        app.state.dispatch = dispatch
        app.state.support = support_agent

        await dispatch.start()
        try:
            yield
        finally:
            await dispatch.stop()
            db.close()

    app = FastAPI(
        title=cfg.app_name,
        version="1.0.0",
        description=(
            "Real-time food delivery dispatch, live tracking, payment webhook, "
            "and grounded AI support backend for Tomato."
        ),
        docs_url="/docs",
        openapi_url="/openapi.json",
        lifespan=lifespan,
    )

    register_exception_handlers(app)
    app.add_middleware(
        RateLimitMiddleware,
        max_requests=cfg.rate_limit_requests,
        window_seconds=cfg.rate_limit_window_seconds,
    )

    app.include_router(eval_hooks.router)
    app.include_router(orders.router)
    app.include_router(riders.router)
    app.include_router(payments.router)
    app.include_router(support.router)

    frontend_index = Path(__file__).resolve().parent / "static" / "index.html"

    @app.get("/", include_in_schema=False)
    async def root():
        if frontend_index.exists():
            return FileResponse(frontend_index, media_type="text/html")
        return {
            "service": cfg.app_name,
            "status": "ok",
            "docs": "/docs",
            "health": "/health",
        }

    @app.get("/health", tags=["System"])
    async def health() -> dict:
        return {
            "status": "ok",
            "location_backend": app.state.location_store.backend_name,
            "online_riders": app.state.location_store.count_online_riders(),
            "eval_hooks_enabled": cfg.enable_eval_hooks,
        }

    return app


app = create_app()
