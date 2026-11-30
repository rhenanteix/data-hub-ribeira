import hashlib
import secrets
import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Optional

from jose import jwt
from passlib.context import CryptContext
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..core.config import settings
from ..core.database import SessionLocal

pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")


@dataclass
class APIKey:
    id: int
    name: str
    key_prefix: str
    scopes: list[str]
    rate_limit_rpm: int
    rate_limit_rph: int
    expires_at: Optional[datetime]
    is_active: bool


@dataclass
class User:
    id: int
    username: str
    email: str
    full_name: str | None
    is_active: bool
    is_superuser: bool
    roles: list[str]


def hash_api_key(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


def generate_api_key() -> tuple[str, str]:
    prefix = "rdh_"
    random_part = secrets.token_urlsafe(32)
    full_key = prefix + random_part
    return full_key, hash_api_key(full_key)


def verify_password(plain_password: str, hashed_password: str) -> bool:
    return pwd_context.verify(plain_password, hashed_password)


def get_password_hash(password: str) -> str:
    return pwd_context.hash(password)


def create_access_token(data: dict[str, Any], expires_delta: timedelta | None = None) -> str:
    to_encode = data.copy()
    expire = datetime.utcnow() + (expires_delta or timedelta(minutes=settings.access_token_expire_minutes))
    to_encode.update({"exp": expire, "iat": datetime.utcnow()})
    return jwt.encode(to_encode, settings.jwt_private_key, algorithm=settings.jwt_algorithm)


def decode_access_token(token: str) -> dict[str, Any] | None:
    try:
        payload = jwt.decode(
            token,
            settings.jwt_public_key,
            algorithms=[settings.jwt_algorithm],
            audience=settings.jwt_audience,
            issuer=settings.jwt_issuer,
        )
        return payload
    except jwt.JWTError:
        return None


def create_refresh_token(data: dict[str, Any], expires_delta: timedelta | None = None) -> str:
    to_encode = data.copy()
    expire = datetime.utcnow() + (expires_delta or timedelta(days=settings.refresh_token_expire_days))
    to_encode.update({"exp": expire, "iat": datetime.utcnow(), "type": "refresh"})
    return jwt.encode(to_encode, settings.jwt_private_key, algorithm=settings.jwt_algorithm)


async def get_active_jwt_keys() -> list[dict[str, Any]]:
    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                SELECT kid, algorithm, public_key, expires_at
                FROM security.jwt_keys
                WHERE is_active = true AND (expires_at IS NULL OR expires_at > now())
                ORDER BY created_at DESC
            """)
        )
        return [
            {"kid": row.kid, "algorithm": row.algorithm, "public_key": row.public_key, "expires_at": row.expires_at}
            for row in result
        ]


async def create_api_key(
    name: str,
    scopes: list[str] | None = None,
    rate_limit_rpm: int = 60,
    rate_limit_rph: int = 1000,
    expires_at: datetime | None = None,
    description: str = "",
) -> tuple[APIKey, str]:
    full_key, key_hash = generate_api_key()
    prefix = full_key[:12]

    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                INSERT INTO security.api_keys
                (key_hash, key_prefix, name, description, scopes, rate_limit_rpm, rate_limit_rph, expires_at)
                VALUES (:hash, :prefix, :name, :desc, :scopes, :rpm, :rph, :expires)
                RETURNING id, name, key_prefix, scopes, rate_limit_rpm, rate_limit_rph, expires_at, is_active
            """),
            {
                "hash": key_hash,
                "prefix": prefix,
                "name": name,
                "desc": description,
                "scopes": json.dumps(scopes or []),
                "rpm": rate_limit_rpm,
                "rph": rate_limit_rph,
                "expires": expires_at,
            },
        )
        await session.commit()
        row = result.first()
        api_key = APIKey(
            id=row.id,
            name=row.name,
            key_prefix=row.key_prefix,
            scopes=row.scopes,
            rate_limit_rpm=row.rate_limit_rpm,
            rate_limit_rph=row.rate_limit_rph,
            expires_at=row.expires_at,
            is_active=row.is_active,
        )
        return api_key, full_key


async def validate_api_key(key: str) -> APIKey | None:
    key_hash = hash_api_key(key)
    prefix = key[:12]

    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                SELECT id, name, key_prefix, scopes, rate_limit_rpm, rate_limit_rph, expires_at, is_active
                FROM security.api_keys
                WHERE key_hash = :hash AND key_prefix = :prefix AND is_active = true
                AND (expires_at IS NULL OR expires_at > now())
            """),
            {"hash": key_hash, "prefix": prefix},
        )
        row = result.first()
        if not row:
            return None

        await session.execute(
            text("UPDATE security.api_keys SET last_used_at = now() WHERE id = :id"),
            {"id": row.id},
        )
        await session.commit()

        return APIKey(
            id=row.id,
            name=row.name,
            key_prefix=row.key_prefix,
            scopes=row.scopes,
            rate_limit_rpm=row.rate_limit_rpm,
            rate_limit_rph=row.rate_limit_rph,
            expires_at=row.expires_at,
            is_active=row.is_active,
        )


async def revoke_api_key(key_id: int) -> bool:
    async with SessionLocal() as session:
        result = await session.execute(
            text("UPDATE security.api_keys SET is_active = false, revoked_at = now() WHERE id = :id"),
            {"id": key_id},
        )
        await session.commit()
        return result.rowcount > 0


async def check_rate_limit(
    identifier: str,
    endpoint: str,
    limit_rpm: int,
    limit_rph: int,
) -> tuple[bool, dict[str, int]]:
    now = datetime.utcnow()
    minute_window = now.replace(second=0, microsecond=0)
    hour_window = now.replace(minute=0, second=0, microsecond=0)

    async with SessionLocal() as session:
        rpm_result = await session.execute(
            text("""
                SELECT requests_count FROM security.rate_limit_buckets
                WHERE identifier = :id AND endpoint_pattern = :endpoint AND window_start = :window
            """),
            {"id": identifier, "endpoint": endpoint, "window": minute_window},
        )
        rpm_row = rpm_result.first()
        current_rpm = rpm_row.requests_count if rpm_row else 0

        rph_result = await session.execute(
            text("""
                SELECT requests_count FROM security.rate_limit_buckets
                WHERE identifier = :id AND endpoint_pattern = :endpoint AND window_start = :window
            """),
            {"id": identifier, "endpoint": endpoint, "window": hour_window},
        )
        rph_row = rph_result.first()
        current_rph = rph_row.requests_count if rph_row else 0

        allowed = current_rpm < limit_rpm and current_rph < limit_rph

        if allowed:
            await session.execute(
                text("""
                    INSERT INTO security.rate_limit_buckets (identifier, endpoint_pattern, requests_count, window_start, window_end, limit_rpm, limit_rph)
                    VALUES (:id, :endpoint, 1, :minute_window, :minute_window + interval '1 minute', :rpm, :rph)
                    ON CONFLICT (identifier, endpoint_pattern, window_start) DO UPDATE SET
                        requests_count = security.rate_limit_buckets.requests_count + 1
                """),
                {"id": identifier, "endpoint": endpoint, "minute_window": minute_window, "rpm": limit_rpm, "rph": limit_rph},
            )
            await session.execute(
                text("""
                    INSERT INTO security.rate_limit_buckets (identifier, endpoint_pattern, requests_count, window_start, window_end, limit_rpm, limit_rph)
                    VALUES (:id, :endpoint, 1, :hour_window, :hour_window + interval '1 hour', :rpm, :rph)
                    ON CONFLICT (identifier, endpoint_pattern, window_start) DO UPDATE SET
                        requests_count = security.rate_limit_buckets.requests_count + 1
                """),
                {"id": identifier, "endpoint": endpoint, "hour_window": hour_window, "rpm": limit_rpm, "rph": limit_rph},
            )
            await session.commit()

        return allowed, {"current_rpm": current_rpm + 1, "limit_rpm": limit_rpm, "current_rph": current_rph + 1, "limit_rph": limit_rph}


async def create_user(
    username: str,
    email: str,
    password: str,
    full_name: str | None = None,
    is_superuser: bool = False,
    roles: list[str] | None = None,
) -> User:
    password_hash = get_password_hash(password)

    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                INSERT INTO security.users (username, email, password_hash, full_name, is_superuser, roles)
                VALUES (:username, :email, :hash, :name, :superuser, :roles)
                RETURNING id, username, email, full_name, is_active, is_superuser, roles
            """),
            {"username": username, "email": email, "hash": password_hash, "name": full_name, "superuser": is_superuser, "roles": json.dumps(roles or [])},
        )
        await session.commit()
        row = result.first()
        return User(
            id=row.id,
            username=row.username,
            email=row.email,
            full_name=row.full_name,
            is_active=row.is_active,
            is_superuser=row.is_superuser,
            roles=row.roles,
        )


async def authenticate_user(username: str, password: str) -> User | None:
    async with SessionLocal() as session:
        result = await session.execute(
            text("SELECT * FROM security.users WHERE username = :username AND is_active = true"),
            {"username": username},
        )
        row = result.first()
        if not row or not verify_password(password, row.password_hash):
            return None

        await session.execute(
            text("UPDATE security.users SET last_login = now() WHERE id = :id"),
            {"id": row.id},
        )
        await session.commit()

        return User(
            id=row.id,
            username=row.username,
            email=row.email,
            full_name=row.full_name,
            is_active=row.is_active,
            is_superuser=row.is_superuser,
            roles=row.roles,
        )


async def get_user_by_id(user_id: int) -> User | None:
    async with SessionLocal() as session:
        result = await session.execute(
            text("SELECT * FROM security.users WHERE id = :id AND is_active = true"),
            {"id": user_id},
        )
        row = result.first()
        if not row:
            return None
        return User(
            id=row.id,
            username=row.username,
            email=row.email,
            full_name=row.full_name,
            is_active=row.is_active,
            is_superuser=row.is_superuser,
            roles=row.roles,
        )


async def create_session(user_id: int, ip_address: str | None = None, user_agent: str | None = None, expires_in_hours: int = 24) -> str:
    token = secrets.token_urlsafe(32)
    token_hash = hashlib.sha256(token.encode()).hexdigest()
    expires_at = datetime.utcnow() + timedelta(hours=expires_in_hours)

    async with SessionLocal() as session:
        await session.execute(
            text("""
                INSERT INTO security.sessions (user_id, token_hash, ip_address, user_agent, expires_at)
                VALUES (:uid, :hash, :ip, :ua, :expires)
            """),
            {"uid": user_id, "hash": token_hash, "ip": ip_address, "ua": user_agent, "expires": expires_at},
        )
        await session.commit()
    return token


async def validate_session(token: str) -> User | None:
    token_hash = hashlib.sha256(token.encode()).hexdigest()

    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                SELECT u.* FROM security.users u
                JOIN security.sessions s ON s.user_id = u.id
                WHERE s.token_hash = :hash AND s.expires_at > now() AND s.revoked_at IS NULL
                AND u.is_active = true
            """),
            {"hash": token_hash},
        )
        row = result.first()
        if not row:
            return None
        return User(
            id=row.id,
            username=row.username,
            email=row.email,
            full_name=row.full_name,
            is_active=row.is_active,
            is_superuser=row.is_superuser,
            roles=row.roles,
        )


async def revoke_session(token: str) -> bool:
    token_hash = hashlib.sha256(token.encode()).hexdigest()

    async with SessionLocal() as session:
        result = await session.execute(
            text("UPDATE security.sessions SET revoked_at = now() WHERE token_hash = :hash"),
            {"hash": token_hash},
        )
        await session.commit()
        return result.rowcount > 0


async def revoke_all_user_sessions(user_id: int) -> int:
    async with SessionLocal() as session:
        result = await session.execute(
            text("UPDATE security.sessions SET revoked_at = now() WHERE user_id = :uid AND revoked_at IS NULL"),
            {"uid": user_id},
        )
        await session.commit()
        return result.rowcount


import json