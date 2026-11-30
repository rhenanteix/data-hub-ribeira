from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..dependencies import get_current_user, get_db, require_scopes
from ...security.auth import User, APIKey
from ...integration.sync import (
    create_external_source,
    list_external_sources,
    get_external_source,
    update_external_source,
    delete_external_source,
    create_sync_job,
    list_sync_jobs,
    get_sync_job,
    run_sync_job,
    get_sync_runs,
)

router = APIRouter(prefix="/integration", tags=["integration"])


class ExternalSourceCreate(BaseModel):
    name: str
    source_type: str
    base_url: str
    config: dict = {}
    auth_config: dict = {}
    schedule_cron: str | None = None
    is_active: bool = True


class ExternalSourceResponse(BaseModel):
    id: int
    name: str
    source_type: str
    base_url: str
    config: dict
    is_active: bool
    schedule_cron: str | None
    last_sync_at: datetime | None
    last_sync_status: str | None
    created_at: datetime
    updated_at: datetime


class SyncJobCreate(BaseModel):
    name: str
    external_source_id: int
    sync_type: str = "full"
    config: dict = {}
    schedule_cron: str | None = None


class SyncJobResponse(BaseModel):
    id: int
    name: str
    external_source_id: int
    sync_type: str
    config: dict
    schedule_cron: str | None
    is_active: bool
    last_run_at: datetime | None
    last_run_status: str | None
    created_at: datetime
    updated_at: datetime


class SyncRunResponse(BaseModel):
    id: int
    sync_job_id: int
    status: str
    started_at: datetime
    completed_at: datetime | None
    records_processed: int
    records_created: int
    records_updated: int
    records_failed: int
    error_message: str | None


class SyncRunRequest(BaseModel):
    config_override: dict = {}


@router.get("/sources", response_model=list[ExternalSourceResponse])
async def list_sources(
    is_active: bool | None = Query(None),
    source_type: str | None = Query(None),
    limit: int = Query(50, le=200),
    offset: int = Query(0, ge=0),
    current: User | APIKey = Depends(require_scopes("admin", "integration:read")),
):
    return await list_external_sources(
        is_active=is_active,
        source_type=source_type,
        limit=limit,
        offset=offset,
    )


@router.get("/sources/{source_id}", response_model=ExternalSourceResponse)
async def get_source(
    source_id: int,
    current: User | APIKey = Depends(require_scopes("admin", "integration:read")),
):
    source = await get_external_source(source_id)
    if not source:
        raise HTTPException(status_code=404, detail="External source not found")
    return source


@router.post("/sources", response_model=ExternalSourceResponse, status_code=status.HTTP_201_CREATED)
async def create_source(
    request: ExternalSourceCreate,
    current: User | APIKey = Depends(require_scopes("admin", "integration:write")),
):
    source_id = await create_external_source(
        name=request.name,
        source_type=request.source_type,
        base_url=request.base_url,
        config=request.config,
        auth_config=request.auth_config,
        schedule_cron=request.schedule_cron,
        is_active=request.is_active,
    )
    return await get_external_source(source_id)


@router.patch("/sources/{source_id}", response_model=ExternalSourceResponse)
async def update_source(
    source_id: int,
    request: ExternalSourceCreate,
    current: User | APIKey = Depends(require_scopes("admin", "integration:write")),
):
    success = await update_external_source(
        source_id=source_id,
        name=request.name,
        source_type=request.source_type,
        base_url=request.base_url,
        config=request.config,
        auth_config=request.auth_config,
        schedule_cron=request.schedule_cron,
        is_active=request.is_active,
    )
    if not success:
        raise HTTPException(status_code=404, detail="External source not found")
    return await get_external_source(source_id)


@router.delete("/sources/{source_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_source(
    source_id: int,
    current: User | APIKey = Depends(require_scopes("admin", "integration:write")),
):
    success = await delete_external_source(source_id)
    if not success:
        raise HTTPException(status_code=404, detail="External source not found")


@router.get("/jobs", response_model=list[SyncJobResponse])
async def list_jobs(
    external_source_id: int | None = Query(None),
    is_active: bool | None = Query(None),
    limit: int = Query(50, le=200),
    offset: int = Query(0, ge=0),
    current: User | APIKey = Depends(require_scopes("admin", "integration:read")),
):
    return await list_sync_jobs(
        external_source_id=external_source_id,
        is_active=is_active,
        limit=limit,
        offset=offset,
    )


@router.get("/jobs/{job_id}", response_model=SyncJobResponse)
async def get_job(
    job_id: int,
    current: User | APIKey = Depends(require_scopes("admin", "integration:read")),
):
    job = await get_sync_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Sync job not found")
    return job


@router.post("/jobs", response_model=SyncJobResponse, status_code=status.HTTP_201_CREATED)
async def create_job(
    request: SyncJobCreate,
    current: User | APIKey = Depends(require_scopes("admin", "integration:write")),
):
    job_id = await create_sync_job(
        name=request.name,
        external_source_id=request.external_source_id,
        sync_type=request.sync_type,
        config=request.config,
        schedule_cron=request.schedule_cron,
    )
    return await get_sync_job(job_id)


@router.post("/jobs/{job_id}/run", response_model=SyncRunResponse)
async def run_job(
    job_id: int,
    request: SyncRunRequest = SyncRunRequest(),
    current: User | APIKey = Depends(require_scopes("admin", "integration:execute")),
):
    run = await run_sync_job(job_id, config_override=request.config_override)
    if not run:
        raise HTTPException(status_code=404, detail="Sync job not found")
    return run


@router.get("/jobs/{job_id}/runs", response_model=list[SyncRunResponse])
async def list_job_runs(
    job_id: int,
    status: str | None = Query(None),
    limit: int = Query(50, le=200),
    offset: int = Query(0, ge=0),
    current: User | APIKey = Depends(require_scopes("admin", "integration:read")),
):
    return await get_sync_runs(job_id=job_id, status=status, limit=limit, offset=offset)