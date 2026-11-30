from typing import Optional
from fastapi import APIRouter, Query, Depends, HTTPException, Body
from pydantic import BaseModel
from sqlalchemy import text

from ribeira_data_hub.api.dependencies import get_db, require_scopes
from ribeira_data_hub.access.export import create_export, generate_export

router = APIRouter(prefix="/exports", tags=["exports"])


class ExportCreate(BaseModel):
    name: str
    description: Optional[str] = None
    query_id: Optional[int] = None
    sql_query: Optional[str] = None
    format: str = "parquet"
    compression: str = "zstd"
    filter_params: Optional[dict] = None
    territory_codes: Optional[list[str]] = None
    indicator_codes: Optional[list[str]] = None
    period_start: Optional[str] = None
    period_end: Optional[str] = None
    expires_in_days: Optional[int] = 30


class ExportResponse(BaseModel):
    id: int
    name: str
    description: Optional[str]
    format: str
    compression: str
    status: str
    row_count: Optional[int]
    file_size_bytes: Optional[int]
    storage_object_key: Optional[str]
    expires_at: Optional[str]
    created_at: str
    completed_at: Optional[str]


@router.post("", response_model=ExportResponse, summary="Create export")
async def create_export_endpoint(
    export: ExportCreate,
    db = Depends(get_db),
    _: None = Depends(require_scopes(["exports:write"]))
):
    if export.query_id:
        eid = await create_export(
            name=export.name,
            description=export.description,
            query_id=export.query_id,
            format=export.format,
            compression=export.compression,
            filter_params=export.filter_params,
            territory_codes=export.territory_codes,
            indicator_codes=export.indicator_codes,
            period_start=export.period_start,
            period_end=export.period_end,
            expires_in_days=export.expires_in_days
        )
    elif export.sql_query:
        from ...access.query_engine import SQLQueryEngine
        engine = SQLQueryEngine()
        from ...access.query_engine import create_saved_query
        qid = await create_saved_query(
            name=f"Export query for {export.name}",
            sql_query=export.sql_query,
            parameters=export.filter_params or {}
        )
        eid = await create_export(
            name=export.name,
            description=export.description,
            query_id=qid,
            format=export.format,
            compression=export.compression,
            filter_params=export.filter_params,
            territory_codes=export.territory_codes,
            indicator_codes=export.indicator_codes,
            period_start=export.period_start,
            period_end=export.period_end,
            expires_in_days=export.expires_in_days
        )
    else:
        raise HTTPException(status_code=400, detail="Either query_id or sql_query must be provided")

    return await get_export(eid, db)


@router.post("/{export_id}/generate", response_model=ExportResponse, summary="Generate export")
async def generate_export_endpoint(
    export_id: int,
    db = Depends(get_db),
    _: None = Depends(require_scopes(["exports:write"]))
):
    result = await generate_export(export_id)
    return await get_export(export_id, db)


async def get_export(export_id: int, db):
    async with db:
        result = await db.execute(text("SELECT * FROM access.exports WHERE id = :id"), {"id": export_id})
        row = result.first()
        if not row:
            raise HTTPException(status_code=404, detail="Export not found")
        return dict(row._mapping)


@router.get("", summary="List exports")
async def list_exports(
    status: Optional[str] = Query(None),
    format: Optional[str] = Query(None),
    limit: int = Query(50, le=200),
    offset: int = Query(0, ge=0),
    db = Depends(get_db),
    _: None = Depends(require_scopes(["exports:read"]))
):
    async with db:
        q = "SELECT * FROM access.exports WHERE 1=1"
        params = {"limit": limit, "offset": offset}

        if status:
            q += " AND status = :status"
            params["status"] = status

        if format:
            q += " AND format = :format"
            params["format"] = format

        q += " ORDER BY created_at DESC LIMIT :limit OFFSET :offset"
        result = await db.execute(text(q), params)
        return [dict(row._mapping) for row in result]


@router.get("/{export_id}", summary="Get export details")
async def get_export_endpoint(
    export_id: int,
    db = Depends(get_db),
    _: None = Depends(require_scopes(["exports:read"]))
):
    return await get_export(export_id, db)


@router.get("/{export_id}/download", summary="Get export download URL")
async def get_export_download(
    export_id: int,
    db = Depends(get_db),
    _: None = Depends(require_scopes(["exports:read"]))
):
    from ...storage.manager import StorageManager
    storage = StorageManager()

    async with db:
        result = await db.execute(text("SELECT storage_object_key FROM access.exports WHERE id = :id"), {"id": export_id})
        row = result.first()
        if not row or not row.storage_object_key:
            raise HTTPException(status_code=404, detail="Export not found or not generated")

        url = await storage.generate_presigned_url(row.storage_object_key, expiration=3600)
        return {"download_url": url, "expires_in": 3600}


@router.delete("/{export_id}", summary="Delete export")
async def delete_export(
    export_id: int,
    db = Depends(get_db),
    _: None = Depends(require_scopes(["exports:write"]))
):
    async with db:
        result = await db.execute(text("SELECT storage_object_key FROM access.exports WHERE id = :id"), {"id": export_id})
        row = result.first()
        if not row:
            raise HTTPException(status_code=404, detail="Export not found")

        await db.execute(text("DELETE FROM access.exports WHERE id = :id"), {"id": export_id})
        await db.commit()

    return {"success": True, "message": "Export deleted"}