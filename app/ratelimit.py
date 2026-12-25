"""Bonus: Pure-ASGI sliding-window rate limiter middleware (zero SSE/WebSocket buffering)."""

from __future__ import annotations

import json
import threading
import time
from collections import deque

from app.errors import error_payload

EXEMPT_PATHS = {"/docs", "/openapi.json", "/redoc", "/health", "/api/eval/actors"}


class RateLimitMiddleware:
    """Pure ASGI per-client sliding-window rate limiter with X-RateLimit-* headers."""

    def __init__(self, app, max_requests: int = 600, window_seconds: int = 60) -> None:
        self.app = app
        self.max_requests = max_requests
        self.window_seconds = window_seconds
        self._lock = threading.Lock()
        self._buckets: dict[str, deque[float]] = {}

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        app_obj = scope.get("app")
        settings = getattr(getattr(app_obj, "state", None), "settings", None)
        if settings is not None and not settings.enable_rate_limit:
            await self.app(scope, receive, send)
            return

        path = scope.get("path", "")
        if path in EXEMPT_PATHS:
            await self.app(scope, receive, send)
            return

        headers_dict = {
            k.decode("latin-1").lower(): v.decode("latin-1")
            for k, v in scope.get("headers", [])
        }
        client = scope.get("client")
        client_key = headers_dict.get("authorization") or (client[0] if client else "unknown")

        now = time.time()
        cutoff = now - self.window_seconds

        with self._lock:
            bucket = self._buckets.setdefault(client_key, deque())
            while bucket and bucket[0] <= cutoff:
                bucket.popleft()
            if len(bucket) >= self.max_requests:
                retry_after = max(1, int(self.window_seconds - (now - bucket[0])))
                body = json.dumps(
                    error_payload(
                        code="RATE_LIMIT_EXCEEDED",
                        message="Too many requests; please slow down",
                        details={"retry_after_seconds": retry_after},
                    )
                ).encode("utf-8")
                await send(
                    {
                        "type": "http.response.start",
                        "status": 429,
                        "headers": [
                            (b"content-type", b"application/json"),
                            (b"retry-after", str(retry_after).encode("ascii")),
                            (b"x-ratelimit-limit", str(self.max_requests).encode("ascii")),
                            (b"x-ratelimit-remaining", b"0"),
                        ],
                    }
                )
                await send({"type": "http.response.body", "body": body})
                return
            bucket.append(now)
            remaining = max(0, self.max_requests - len(bucket))

        async def send_with_headers(message):
            if message["type"] == "http.response.start":
                headers = list(message.get("headers", []))
                headers.append((b"x-ratelimit-limit", str(self.max_requests).encode("ascii")))
                headers.append((b"x-ratelimit-remaining", str(remaining).encode("ascii")))
                message = {**message, "headers": headers}
            await send(message)

        await self.app(scope, receive, send_with_headers)
