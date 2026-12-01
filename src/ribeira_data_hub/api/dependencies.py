from typing import Annotated, Optional
from fastapi import Depends, Header, HTTPException, Request, status
from sqlalchemy.ext.asyncio import AsyncSession

from ..core.database import get_session
from ..security.auth import APIKey, User, validate_api_key, validate_session, check_rate_limit
from ..security.audit import log_api_access

get_db = get_session


async def get_current_user(
    authorization: Annotated[str | None, Header()] = None,
    x_api_key: Annotated[str | None, Header(alias="X-API-Key")] = None,
    request: Request = None,
) -> User | APIKey:
    if x_api_key:
        api_key = await validate_api_key(x_api_key)
        if not api_key:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid or expired API key",
            )
        allowed, rate_info = await check_rate_limit(
            identifier=f"api_key:{api_key.id}",
            endpoint=str(request.url.path) if request else "unknown",
            limit_rpm=api_key.rate_limit_rpm,
            limit_rph=api_key.rate_limit_rph,
        )
        if not allowed:
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail="Rate limit exceeded",
                headers={
                    "X-RateLimit-Limit-Minute": str(api_key.rate_limit_rpm),
                    "X-RateLimit-Remaining-Minute": str(max(0, api_key.rate_limit_rpm - rate_info["current_rpm"])),
                    "X-RateLimit-Limit-Hour": str(api_key.rate_limit_rph),
                    "X-RateLimit-Remaining-Hour": str(max(0, api_key.rate_limit_rph - rate_info["current_rph"])),
                },
            )
        request.state.api_key = api_key
        request.state.auth_type = "api_key"
        return api_key

    if authorization and authorization.startswith("Bearer "):
        token = authorization[7:]
        from ..security.auth import decode_access_token, get_user_by_id
        payload = decode_access_token(token)
        if not payload:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid or expired token",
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
        request.state.user = user
        request.state.auth_type = "jwt"
        return user

    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Authentication required",
        headers={"WWW-Authenticate": "Bearer"},
    )


async def get_optional_user(
    authorization: Annotated[str | None, Header()] = None,
    x_api_key: Annotated[str | None, Header(alias="X-API-Key")] = None,
    request: Request = None,
) -> User | APIKey | None:
    try:
        return await get_current_user(authorization, x_api_key, request)
    except HTTPException:
        return None


def require_scopes(*required_scopes: str | list[str]):
    # Normalize to list
    scopes = []
    for arg in required_scopes:
        if isinstance(arg, list):
            scopes.extend(arg)
        else:
            scopes.append(arg)
    
    async def scope_checker(current: User | APIKey = Depends(get_current_user)) -> User | APIKey:
        if isinstance(current, APIKey):
            if not any(scope in current.scopes for scope in scopes):
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail=f"Required scopes: {', '.join(scopes)}",
                )
        elif isinstance(current, User):
            if not current.is_superuser and not any(role in current.roles for role in scopes):
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail=f"Required roles: {', '.join(scopes)}",
                )
        return current
    return scope_checker


async def audit_middleware(request: Request, call_next):
    start_time = time.time()
    correlation_id = request.headers.get("X-Correlation-ID")

    response = await call_next(request)

    process_time = int((time.time() - start_time) * 1000)

    actor_type = "anonymous"
    actor_id = "anonymous"
    actor_name = None

    if hasattr(request.state, "auth_type"):
        if request.state.auth_type == "api_key":
            actor_type = "api_key"
            actor_id = str(request.state.api_key.id)
            actor_name = request.state.api_key.name
        elif request.state.auth_type == "jwt":
            actor_type = "user"
            actor_id = str(request.state.user.id)
            actor_name = request.state.user.username

    await log_api_access(
        endpoint=str(request.url.path),
        method=request.method,
        status_code=response.status_code,
        response_time_ms=process_time,
        actor_type=actor_type,
        actor_id=actor_id,
        actor_name=actor_name,
        ip_address=request.client.host if request.client else None,
        user_agent=request.headers.get("User-Agent"),
        correlation_id=correlation_id,
    )

    response.headers["X-Process-Time"] = str(process_time)
    return response


import time