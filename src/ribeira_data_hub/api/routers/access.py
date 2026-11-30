from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..dependencies import get_current_user, get_db, require_scopes
from ...access.query_engine import (
    SQLQueryEngine,
    get_saved_query,
    list_saved_queries,
    create_saved_query,
    record_query_execution,
    QueryResult,
)
from ...access.export import (
    create_export,
    generate_export,
    list_exports,
    get_export,
    ExportResult,
)
from ...access.webhooks import (
    create_webhook_subscription,
    list_webhook_subscriptions,
    trigger_webhook,
    get_webhook_deliveries,
)
from ...access.versions import (
    register_api_version,
    list_api_versions,
    get_api_version,
    deprecate_api_version,
    generate_openapi_for_version,
)
from ...security.auth import User, APIKey
from ...core.config import settings

router = APIRouter(prefix="/access", tags=["data access"])


class SavedQueryCreate(BaseModel):
    name: str
    sql_query: str
    description: str = ""
    parameters: dict = {}
    tags: list[str] = []
    is_public: bool = False


class SavedQueryResponse(BaseModel):
    id: int
    name: str
    description: str
    sql_query: str
    parameters: dict
    tags: list[str]
    is_public: bool
    owner_type: str
    owner_id: str
    created_at: datetime
    updated_at: datetime


class QueryExecuteRequest(BaseModel):
    query_id: int | None = None
    sql_query: str | None = None
    parameters: dict = {}


class QueryExecuteResponse(BaseModel):
    columns: list[str]
    rows: list[dict]
    row_count: int
    execution_time_ms: int


class ExportCreateRequest(BaseModel):
    name: str
    description: str = ""
    query_id: int | None = None
    format: str = "parquet"
    compression: str = "snappy"
    filter_params: dict = {}
    territory_codes: list[str] = []
    indicator_codes: list[str] = []
    period_start: str | None = None
    period_end: str | None = None
    expires_in_days: int = 7


class ExportResponse(BaseModel):
    export_id: int
    storage_key: str
    file_size_bytes: int
    row_count: int
    format: str


class WebhookCreateRequest(BaseModel):
    name: str
    url: str
    events: list[str]
    secret: str | None = None
    headers: dict = {}
    retry_policy: dict | None = None


class WebhookSubscriptionResponse(BaseModel):
    id: int
    name: str
    url: str
    events: list[str]
    is_active: bool
    owner_type: str
    owner_id: str
    last_triggered_at: datetime | None
    failure_count: int
    created_at: datetime


class WebhookTriggerRequest(BaseModel):
    event_type: str
    payload: dict
    correlation_id: str | None = None


class APIVersionCreate(BaseModel):
    version: str
    title: str
    description: str = ""
    openapi_spec: dict | None = None
    deprecated: bool = False
    sunset_date: str | None = None


@router.get("/queries", response_model=list[SavedQueryResponse])
async def list_queries(
    is_public: bool | None = Query(None),
    limit: int = Query(50, le=200),
    offset: int = Query(0, ge=0),
    current: User | APIKey = Depends(require_scopes("admin", "queries:read")),
):
    owner_type = "api_key" if isinstance(current, APIKey) else "user"
    owner_id = str(current.id)
    return await list_saved_queries(owner_type=owner_type, owner_id=owner_id, is_public=is_public, limit=limit, offset=offset)


@router.get("/queries/{query_id}", response_model=SavedQueryResponse)
async def get_query(
    query_id: int,
    current: User | APIKey = Depends(require_scopes("admin", "queries:read")),
):
    query = await get_saved_query(query_id)
    if not query:
        raise HTTPException(status_code=404, detail="Query not found")
    return query


@router.post("/queries", response_model=SavedQueryResponse, status_code=status.HTTP_201_CREATED)
async def create_query(
    request: SavedQueryCreate,
    current: User | APIKey = Depends(require_scopes("admin", "queries:write")),
):
    owner_type = "api_key" if isinstance(current, APIKey) else "user"
    owner_id = str(current.id)
    query_id = await create_saved_query(
        name=request.name,
        sql_query=request.sql_query,
        description=request.description,
        parameters=request.parameters,
        tags=request.tags,
        is_public=request.is_public,
        owner_type=owner_type,
        owner_id=owner_id,
    )
    query = await get_saved_query(query_id)
    return query


@router.post("/queries/execute", response_model=QueryExecuteResponse)
async def execute_query(
    request: QueryExecuteRequest,
    current: User | APIKey = Depends(require_scopes("admin", "queries:execute")),
):
    engine = SQLQueryEngine()

    if request.query_id:
        saved_query = await get_saved_query(request.query_id)
        if not saved_query:
            raise HTTPException(status_code=404, detail="Saved query not found")
        sql_query = saved_query["sql_query"]
        parameters = {**saved_query.get("parameters", {}), **request.parameters}
        saved_query_id = request.query_id
    elif request.sql_query:
        sql_query = request.sql_query
        parameters = request.parameters
        saved_query_id = None
    else:
        raise HTTPException(status_code=400, detail="Either query_id or sql_query must be provided")

    actor_type = "api_key" if isinstance(current, APIKey) else "user"
    actor_id = str(current.id)
    actor_name = current.name if isinstance(current, APIKey) else current.username

    try:
        result = await engine.execute(
            sql=sql_query,
            parameters=parameters,
            actor_type=actor_type,
            actor_id=actor_id,
            actor_name=actor_name,
            saved_query_id=saved_query_id,
        )

        await record_query_execution(
            saved_query_id=saved_query_id,
            sql_query=sql_query,
            parameters=parameters,
            actor_type=actor_type,
            actor_id=actor_id,
            actor_name=actor_name,
            status="success",
            row_count=result.row_count,
            bytes_returned=sum(len(str(v)) for row in result.rows for v in row.values()),
            execution_time_ms=result.execution_time_ms,
        )

        return QueryExecuteResponse(
            columns=result.columns,
            rows=result.rows,
            row_count=result.row_count,
            execution_time_ms=result.execution_time_ms,
        )

    except Exception as e:
        await record_query_execution(
            saved_query_id=saved_query_id,
            sql_query=sql_query,
            parameters=parameters,
            actor_type=actor_type,
            actor_id=actor_id,
            actor_name=actor_name,
            status="failed",
            error_message=str(e),
        )
        raise HTTPException(status_code=400, detail=str(e))


@router.get("/exports", response_model=list[ExportResponse])
async def list_exports_endpoint(
    status: str | None = Query(None),
    limit: int = Query(50, le=200),
    offset: int = Query(0, ge=0),
    current: User | APIKey = Depends(require_scopes("admin", "exports:read")),
):
    requested_by_type = "api_key" if isinstance(current, APIKey) else "user"
    requested_by_id = str(current.id)
    exports = await list_exports(requested_by_type=requested_by_type, requested_by_id=requested_by_id, status=status, limit=limit, offset=offset)
    return [
        ExportResponse(
            export_id=e["id"],
            storage_key=e["storage_object_key"] or "",
            file_size_bytes=e["file_size_bytes"] or 0,
            row_count=e["row_count"] or 0,
            format=e["format"],
        )
        for e in exports
    ]


@router.post("/exports", response_model=ExportResponse, status_code=status.HTTP_201_CREATED)
async def create_export_endpoint(
    request: ExportCreateRequest,
    current: User | APIKey = Depends(require_scopes("admin", "exports:write")),
):
    requested_by_type = "api_key" if isinstance(current, APIKey) else "user"
    requested_by_id = str(current.id)

    export_id = await create_export(
        name=request.name,
        description=request.description,
        query_id=request.query_id,
        format=request.format,
        compression=request.compression,
        filter_params=request.filter_params,
        territory_codes=request.territory_codes,
        indicator_codes=request.indicator_codes,
        period_start=request.period_start,
        period_end=request.period_end,
        requested_by_type=requested_by_type,
        requested_by_id=requested_by_id,
        expires_in_days=request.expires_in_days,
    )

    result = await generate_export(export_id)
    return ExportResponse(
        export_id=result.export_id,
        storage_key=result.storage_key,
        file_size_bytes=result.file_size_bytes,
        row_count=result.row_count,
        format=result.format,
    )


@router.get("/exports/{export_id}")
async def get_export_endpoint(
    export_id: int,
    current: User | APIKey = Depends(require_scopes("admin", "exports:read")),
):
    export = await get_export(export_id)
    if not export:
        raise HTTPException(status_code=404, detail="Export not found")
    return export


@router.get("/webhooks", response_model=list[WebhookSubscriptionResponse])
async def list_webhooks(
    is_active: bool | None = Query(None),
    limit: int = Query(50, le=200),
    offset: int = Query(0, ge=0),
    current: User | APIKey = Depends(require_scopes("admin", "webhooks:read")),
):
    owner_type = "api_key" if isinstance(current, APIKey) else "user"
    owner_id = str(current.id)
    return await list_webhook_subscriptions(owner_type=owner_type, owner_id=owner_id, is_active=is_active, limit=limit, offset=offset)


@router.post("/webhooks", response_model=WebhookSubscriptionResponse, status_code=status.HTTP_201_CREATED)
async def create_webhook_endpoint(
    request: WebhookCreateRequest,
    current: User | APIKey = Depends(require_scopes("admin", "webhooks:write")),
):
    owner_type = "api_key" if isinstance(current, APIKey) else "user"
    owner_id = str(current.id)

    sub_id = await create_webhook_subscription(
        name=request.name,
        url=request.url,
        events=request.events,
        secret=request.secret,
        headers=request.headers,
        retry_policy=request.retry_policy,
        owner_type=owner_type,
        owner_id=owner_id,
    )
    subs = await list_webhook_subscriptions(owner_type=owner_type, owner_id=owner_id, limit=1, offset=0)
    return subs[0] if subs else {"id": sub_id}


@router.post("/webhooks/trigger")
async def trigger_webhook_endpoint(
    request: WebhookTriggerRequest,
    current: User | APIKey = Depends(require_scopes("admin", "webhooks:trigger")),
):
    results = await trigger_webhook(request.event_type, request.payload, request.correlation_id)
    return {
        "triggered": len(results),
        "results": [
            {
                "delivery_id": r.delivery_id,
                "success": r.success,
                "status_code": r.status_code,
                "error": r.error_message,
            }
            for r in results
        ],
    }


@router.get("/webhooks/{subscription_id}/deliveries")
async def get_webhook_deliveries_endpoint(
    subscription_id: int,
    status: str | None = Query(None),
    limit: int = Query(50, le=200),
    offset: int = Query(0, ge=0),
    current: User | APIKey = Depends(require_scopes("admin", "webhooks:read")),
):
    return await get_webhook_deliveries(subscription_id=subscription_id, status=status, limit=limit, offset=offset)


@router.get("/versions", response_model=list[dict])
async def list_api_versions_endpoint(
    deprecated: bool | None = Query(None),
    current: User | APIKey = Depends(require_scopes("admin", "versions:read")),
):
    return await list_api_versions(deprecated=deprecated)


@router.post("/versions", status_code=status.HTTP_201_CREATED)
async def create_api_version_endpoint(
    request: APIVersionCreate,
    current: User | APIKey = Depends(require_scopes("admin", "versions:write")),
):
    from datetime import datetime

    sunset = None
    if request.sunset_date:
        sunset = datetime.fromisoformat(request.sunset_date)

    await register_api_version(
        version=request.version,
        title=request.title,
        description=request.description,
        openapi_spec=request.openapi_spec,
        deprecated=request.deprecated,
        sunset_date=sunset,
    )
    return {"message": f"API version {request.version} registered"}


@router.get("/versions/{version}")
async def get_api_version_endpoint(
    version: str,
    current: User | APIKey = Depends(require_scopes("admin", "versions:read")),
):
    ver = await get_api_version(version)
    if not ver:
        raise HTTPException(status_code=404, detail="API version not found")
    return ver


@router.post("/versions/{version}/deprecate")
async def deprecate_api_version_endpoint(
    version: str,
    sunset_date: str | None = None,
    current: User | APIKey = Depends(require_scopes("admin", "versions:write")),
):
    from datetime import datetime

    sunset = None
    if sunset_date:
        sunset = datetime.fromisoformat(sunset_date)

    success = await deprecate_api_version(version, sunset_date=sunset)
    if not success:
        raise HTTPException(status_code=404, detail="API version not found")
    return {"message": f"API version {version} deprecated"}


@router.get("/openapi/{version}")
async def get_openapi_spec(
    version: str,
    current: User | APIKey = Depends(require_scopes("admin", "versions:read")),
):
    from ...main import app

    spec = await generate_openapi_for_version(app, version)
    return spec