"""Pure-stdlib HS256 JWT signing/verification, password hashing, and RBAC dependencies."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import time
from dataclasses import dataclass
from typing import Any, Optional

from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.errors import AppError

VALID_ROLES = {"customer", "restaurant", "rider", "admin"}
_bearer_scheme = HTTPBearer(auto_error=False)


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(data: str) -> bytes:
    padding = "=" * (-len(data) % 4)
    return base64.urlsafe_b64decode((data + padding).encode("ascii"))


def hash_password(password: str, salt: Optional[str] = None) -> str:
    salt_hex = salt or secrets.token_hex(16)
    digest = hashlib.pbkdf2_hmac(
        "sha256",
        password.encode("utf-8"),
        salt_hex.encode("utf-8"),
        120_000,
    ).hex()
    return f"pbkdf2_sha256${salt_hex}${digest}"


def verify_password(password: str, stored_hash: str) -> bool:
    try:
        scheme, salt_hex, expected_hex = stored_hash.split("$", 2)
    except ValueError:
        return False
    if scheme != "pbkdf2_sha256":
        return False
    actual = hashlib.pbkdf2_hmac(
        "sha256",
        password.encode("utf-8"),
        salt_hex.encode("utf-8"),
        120_000,
    ).hex()
    return hmac.compare_digest(actual, expected_hex)


def create_access_token(
    *,
    subject: str,
    role: str,
    secret: str,
    expire_minutes: int = 1440,
    extra: Optional[dict[str, Any]] = None,
) -> str:
    if role not in VALID_ROLES:
        raise ValueError(f"Unsupported role: {role}")
    now = int(time.time())
    header = {"alg": "HS256", "typ": "JWT"}
    payload: dict[str, Any] = {
        "sub": subject,
        "role": role,
        "iat": now,
        "exp": now + max(60, int(expire_minutes) * 60),
        "jti": secrets.token_hex(8),
    }
    if extra:
        payload.update(extra)
    header_b64 = _b64url_encode(json.dumps(header, separators=(",", ":"), sort_keys=True).encode("utf-8"))
    payload_b64 = _b64url_encode(json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8"))
    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    sig = hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
    return f"{header_b64}.{payload_b64}.{_b64url_encode(sig)}"


def decode_access_token(token: str, secret: str) -> dict[str, Any]:
    parts = token.split(".")
    if len(parts) != 3:
        raise AppError(401, "INVALID_TOKEN", "Malformed JWT token")
    header_b64, payload_b64, sig_b64 = parts
    try:
        header = json.loads(_b64url_decode(header_b64).decode("utf-8"))
    except Exception as exc:
        raise AppError(401, "INVALID_TOKEN", "Invalid JWT header") from exc
    if header.get("alg") != "HS256":
        raise AppError(401, "INVALID_TOKEN", "Unsupported JWT signing algorithm")

    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    expected_sig = hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
    try:
        actual_sig = _b64url_decode(sig_b64)
    except Exception as exc:
        raise AppError(401, "INVALID_TOKEN", "Invalid JWT signature encoding") from exc
    if not hmac.compare_digest(expected_sig, actual_sig):
        raise AppError(401, "INVALID_TOKEN", "Invalid JWT signature")

    try:
        payload = json.loads(_b64url_decode(payload_b64).decode("utf-8"))
    except Exception as exc:
        raise AppError(401, "INVALID_TOKEN", "Invalid JWT payload") from exc

    now = int(time.time())
    exp = payload.get("exp")
    if not isinstance(exp, (int, float)) or exp < now:
        raise AppError(401, "TOKEN_EXPIRED", "JWT token has expired")
    if not payload.get("sub") or payload.get("role") not in VALID_ROLES:
        raise AppError(401, "INVALID_TOKEN", "JWT missing valid subject or role claim")
    return payload


@dataclass(frozen=True)
class Actor:
    id: str
    role: str
    email: Optional[str] = None
    name: Optional[str] = None


def extract_token_from_request(
    request: Request, credentials: Optional[HTTPAuthorizationCredentials]
) -> Optional[str]:
    if credentials and credentials.scheme.lower() == "bearer" and credentials.credentials:
        return credentials.credentials
    # Support query param token for browser EventSource (SSE) & WebSocket clients
    q_token = request.query_params.get("token")
    if q_token:
        return q_token
    return None


async def get_current_actor(
    request: Request,
    credentials: Optional[HTTPAuthorizationCredentials] = Depends(_bearer_scheme),
) -> Actor:
    token = extract_token_from_request(request, credentials)
    if not token:
        raise AppError(401, "UNAUTHORIZED", "Missing Bearer JWT token")
    settings = request.app.state.settings
    payload = decode_access_token(token, settings.jwt_secret)
    actor = Actor(
        id=str(payload["sub"]),
        role=str(payload["role"]),
        email=payload.get("email"),
        name=payload.get("name"),
    )
    request.state.actor_id = actor.id
    request.state.actor_role = actor.role
    return actor


async def get_optional_actor(
    request: Request,
    credentials: Optional[HTTPAuthorizationCredentials] = Depends(_bearer_scheme),
) -> Optional[Actor]:
    token = extract_token_from_request(request, credentials)
    if not token:
        return None
    settings = request.app.state.settings
    payload = decode_access_token(token, settings.jwt_secret)
    actor = Actor(
        id=str(payload["sub"]),
        role=str(payload["role"]),
        email=payload.get("email"),
        name=payload.get("name"),
    )
    request.state.actor_id = actor.id
    request.state.actor_role = actor.role
    return actor


def require_roles(*allowed_roles: str):
    allowed = set(allowed_roles)

    async def _checker(actor: Actor = Depends(get_current_actor)) -> Actor:
        if actor.role not in allowed:
            raise AppError(
                403,
                "FORBIDDEN",
                f"Role '{actor.role}' is not permitted for this action",
                {"required_roles": sorted(allowed), "actual_role": actor.role},
            )
        return actor

    return _checker

