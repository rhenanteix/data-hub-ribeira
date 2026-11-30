from datetime import timedelta
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, EmailStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..dependencies import get_current_user, get_db, require_scopes
from ...security.auth import (
    APIKey,
    User,
    create_access_token,
    create_refresh_token,
    create_api_key,
    revoke_api_key,
    create_user,
    authenticate_user,
    create_session,
    validate_session,
    revoke_session,
    revoke_all_user_sessions,
    get_active_jwt_keys,
)
from ...core.config import settings

router = APIRouter(prefix="/auth", tags=["authentication"])


class TokenRequest(BaseModel):
    username: str
    password: str


class TokenResponse(BaseModel):
    access_token: str
    refresh_token: str
    token_type: str = "bearer"
    expires_in: int


class RefreshTokenRequest(BaseModel):
    refresh_token: str


class APIKeyCreateRequest(BaseModel):
    name: str
    scopes: list[str] | None = None
    rate_limit_rpm: int = 60
    rate_limit_rph: int = 1000
    expires_in_days: int | None = None
    description: str = ""


class APIKeyCreateResponse(BaseModel):
    id: int
    name: str
    key_prefix: str
    key: str
    scopes: list[str]
    rate_limit_rpm: int
    rate_limit_rph: int
    expires_at: str | None


class APIKeyListResponse(BaseModel):
    id: int
    name: str
    key_prefix: str
    scopes: list[str]
    rate_limit_rpm: int
    rate_limit_rph: int
    expires_at: str | None
    is_active: bool
    last_used_at: str | None
    created_at: str


class UserCreateRequest(BaseModel):
    username: str
    email: EmailStr
    password: str
    full_name: str | None = None


class UserResponse(BaseModel):
    id: int
    username: str
    email: str
    full_name: str | None
    is_active: bool
    is_superuser: bool
    roles: list[str]
    created_at: str


class SessionCreateRequest(BaseModel):
    expires_in_hours: int = 24


class JWKSResponse(BaseModel):
    keys: list[dict]


@router.post("/login", response_model=TokenResponse)
async def login(
    request: TokenRequest,
    db: AsyncSession = Depends(get_db),
):
    user = await authenticate_user(request.username, request.password)
    if not user:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid credentials",
            headers={"WWW-Authenticate": "Bearer"},
        )

    access_token = create_access_token(
        data={"sub": str(user.id), "username": user.username, "roles": user.roles},
        expires_delta=timedelta(minutes=settings.access_token_expire_minutes),
    )
    refresh_token = create_refresh_token(
        data={"sub": str(user.id), "username": user.username},
        expires_delta=timedelta(days=settings.refresh_token_expire_days),
    )

    return TokenResponse(
        access_token=access_token,
        refresh_token=refresh_token,
        expires_in=settings.access_token_expire_minutes * 60,
    )


@router.post("/refresh", response_model=TokenResponse)
async def refresh_token(request: RefreshTokenRequest):
    from ..security.auth import decode_access_token, get_user_by_id

    payload = decode_access_token(request.refresh_token)
    if not payload or payload.get("type") != "refresh":
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid refresh token",
        )

    user_id = payload.get("sub")
    if not user_id:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid token payload",
        )

    user = await get_user_by_id(int(user_id))
    if not user:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="User not found",
        )

    access_token = create_access_token(
        data={"sub": str(user.id), "username": user.username, "roles": user.roles},
        expires_delta=timedelta(minutes=settings.access_token_expire_minutes),
    )
    new_refresh_token = create_refresh_token(
        data={"sub": str(user.id), "username": user.username},
        expires_delta=timedelta(days=settings.refresh_token_expire_days),
    )

    return TokenResponse(
        access_token=access_token,
        refresh_token=new_refresh_token,
        expires_in=settings.access_token_expire_minutes * 60,
    )


@router.get("/jwks", response_model=JWKSResponse)
async def get_jwks():
    keys = await get_active_jwt_keys()
    jwks_keys = []
    for key in keys:
        jwks_keys.append({
            "kty": "RSA",
            "kid": key["kid"],
            "use": "sig",
            "alg": key["algorithm"],
            "n": key["public_key"],  # Should be modulus in JWKS format
        })
    return {"keys": jwks_keys}


@router.post("/api-keys", response_model=APIKeyCreateResponse, dependencies=[Depends(require_scopes("admin", "api_keys:write"))])
async def create_api_key_endpoint(
    request: APIKeyCreateRequest,
    current: User | APIKey = Depends(get_current_user),
):
    from datetime import datetime, timedelta

    expires_at = None
    if request.expires_in_days:
        expires_at = datetime.utcnow() + timedelta(days=request.expires_in_days)

    actor_id = str(current.id) if isinstance(current, User) else f"api_key:{current.id}"

    api_key, full_key = await create_api_key(
        name=request.name,
        scopes=request.scopes,
        rate_limit_rpm=request.rate_limit_rpm,
        rate_limit_rph=request.rate_limit_rph,
        expires_at=expires_at,
        description=request.description,
    )

    return APIKeyCreateResponse(
        id=api_key.id,
        name=api_key.name,
        key_prefix=api_key.key_prefix,
        key=full_key,
        scopes=api_key.scopes,
        rate_limit_rpm=api_key.rate_limit_rpm,
        rate_limit_rph=api_key.rate_limit_rph,
        expires_at=api_key.expires_at.isoformat() if api_key.expires_at else None,
    )


@router.get("/api-keys", response_model=list[APIKeyListResponse], dependencies=[Depends(require_scopes("admin", "api_keys:read"))])
async def list_api_keys(current: User | APIKey = Depends(get_current_user)):
    from ...core.database import SessionLocal

    async with SessionLocal() as session:
        if isinstance(current, User) and current.is_superuser:
            result = await session.execute(text("SELECT * FROM security.api_keys ORDER BY created_at DESC"))
        else:
            result = await session.execute(
                text("SELECT * FROM security.api_keys WHERE id = :id"),
                {"id": current.id if isinstance(current, APIKey) else 0},
            )
        return [
            APIKeyListResponse(
                id=row.id,
                name=row.name,
                key_prefix=row.key_prefix,
                scopes=row.scopes,
                rate_limit_rpm=row.rate_limit_rpm,
                rate_limit_rph=row.rate_limit_rph,
                expires_at=row.expires_at.isoformat() if row.expires_at else None,
                is_active=row.is_active,
                last_used_at=row.last_used_at.isoformat() if row.last_used_at else None,
                created_at=row.created_at.isoformat(),
            )
            for row in result
        ]


@router.delete("/api-keys/{key_id}", dependencies=[Depends(require_scopes("admin", "api_keys:write"))])
async def revoke_api_key_endpoint(key_id: int, current: User | APIKey = Depends(get_current_user)):
    success = await revoke_api_key(key_id)
    if not success:
        raise HTTPException(status_code=404, detail="API key not found")
    return {"message": "API key revoked"}


@router.post("/users", response_model=UserResponse, dependencies=[Depends(require_scopes("admin", "users:write"))])
async def create_user_endpoint(request: UserCreateRequest, current: User = Depends(get_current_user)):
    user = await create_user(
        username=request.username,
        email=request.email,
        password=request.password,
        full_name=request.full_name,
    )
    return UserResponse(
        id=user.id,
        username=user.username,
        email=user.email,
        full_name=user.full_name,
        is_active=user.is_active,
        is_superuser=user.is_superuser,
        roles=user.roles,
        created_at=datetime.utcnow().isoformat(),
    )


@router.get("/me", response_model=UserResponse)
async def get_current_user_info(current: User | APIKey = Depends(get_current_user)):
    if isinstance(current, APIKey):
        raise HTTPException(status_code=400, detail="API keys cannot access this endpoint")
    return UserResponse(
        id=current.id,
        username=current.username,
        email=current.email,
        full_name=current.full_name,
        is_active=current.is_active,
        is_superuser=current.is_superuser,
        roles=current.roles,
        created_at=datetime.utcnow().isoformat(),
    )


@router.post("/sessions", dependencies=[Depends(require_scopes("admin", "sessions:write"))])
async def create_session_endpoint(
    request: SessionCreateRequest,
    current: User = Depends(get_current_user),
):
    token = await create_session(
        user_id=current.id,
        expires_in_hours=request.expires_in_hours,
    )
    return {"token": token, "expires_in_hours": request.expires_in_hours}


@router.delete("/sessions", dependencies=[Depends(get_current_user)])
async def revoke_current_session(current: User | APIKey = Depends(get_current_user)):
    if isinstance(current, User):
        count = await revoke_all_user_sessions(current.id)
        return {"message": f"Revoked {count} sessions"}
    else:
        return {"message": "Use API key revocation instead"}


from datetime import datetime