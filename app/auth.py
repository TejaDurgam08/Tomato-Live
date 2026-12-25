"""Standard HS256 JWT authentication and role-based access control."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time
from dataclasses import dataclass
from typing import Iterable

from fastapi import Depends, Query, Request

from app.errors import APIError

VALID_ROLES = {"customer", "restaurant", "rider", "admin"}


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(encoded: str) -> bytes:
    padding = "=" * (-len(encoded) % 4)
    return base64.urlsafe_b64decode(encoded + padding)


def create_access_token(
    actor_id: str,
    role: str,
    secret: str,
    ttl_seconds: int = 86400,
) -> str:
    if role not in VALID_ROLES:
        raise ValueError(f"Unsupported role: {role}")
    now = int(time.time())
    header = {"alg": "HS256", "typ": "JWT"}
    payload = {
        "sub": actor_id,
        "role": role,
        "iat": now,
        "exp": now + ttl_seconds,
    }
    header_b64 = _b64url_encode(
        json.dumps(header, separators=(",", ":"), sort_keys=True).encode("utf-8")
    )
    payload_b64 = _b64url_encode(
        json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    )
    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    sig = hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
    return f"{header_b64}.{payload_b64}.{_b64url_encode(sig)}"


def decode_access_token(token: str, secret: str) -> dict:
    parts = token.split(".")
    if len(parts) != 3:
        raise APIError(401, "INVALID_TOKEN", "Malformed JWT token")
    header_b64, payload_b64, sig_b64 = parts
    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    expected_sig = _b64url_encode(
        hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
    )
    if not hmac.compare_digest(sig_b64, expected_sig):
        raise APIError(401, "INVALID_TOKEN", "Invalid JWT signature")
    try:
        header = json.loads(_b64url_decode(header_b64).decode("utf-8"))
        payload = json.loads(_b64url_decode(payload_b64).decode("utf-8"))
    except Exception as exc:
        raise APIError(401, "INVALID_TOKEN", "Could not decode JWT payload") from exc
    if header.get("alg") != "HS256":
        raise APIError(401, "INVALID_TOKEN", "Unsupported JWT algorithm")
    exp = payload.get("exp")
    if not isinstance(exp, (int, float)) or time.time() > exp:
        raise APIError(401, "TOKEN_EXPIRED", "JWT token has expired")
    if payload.get("role") not in VALID_ROLES or not payload.get("sub"):
        raise APIError(401, "INVALID_TOKEN", "Invalid JWT claims")
    return payload


@dataclass(frozen=True)
class Actor:
    id: str
    role: str


def extract_bearer_token(request: Request, query_token: str | None = None) -> str:
    auth_header = request.headers.get("Authorization")
    if auth_header:
        parts = auth_header.split(" ", 1)
        if len(parts) == 2 and parts[0].lower() == "bearer" and parts[1].strip():
            return parts[1].strip()
        raise APIError(401, "UNAUTHORIZED", "Invalid Authorization header format")
    if query_token:
        return query_token.strip()
    raise APIError(401, "UNAUTHORIZED", "Missing bearer token")


async def get_current_actor(
    request: Request,
    token: str | None = Query(default=None, include_in_schema=False),
) -> Actor:
    raw_token = extract_bearer_token(request, token)
    secret = request.app.state.settings.jwt_secret
    claims = decode_access_token(raw_token, secret)
    return Actor(id=str(claims["sub"]), role=str(claims["role"]))


def require_roles(*allowed_roles: str):
    allowed: set[str] = set(allowed_roles)

    async def dependency(actor: Actor = Depends(get_current_actor)) -> Actor:
        if actor.role not in allowed:
            raise APIError(
                403,
                "FORBIDDEN",
                f"Role '{actor.role}' is not permitted for this endpoint",
                details={"allowed_roles": sorted(allowed)},
            )
        return actor

    return dependency
