from typing import Optional
from fastapi import APIRouter, Query, Depends, HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ribeira_data_hub.api.dependencies import get_db, require_scopes
from ribeira_data_hub.catalog.discovery import discovery_engine, dataset_registry
from ribeira_data_hub.catalog.processor import large_dataset_processor
from ribeira_data_hub.catalog.schema_evolution import schema_evolution_engine
from ribeira_data_hub.territory.resolver import territory_resolver
from ribeira_data_hub.connectors.registry.registry import all_connectors, get_by_source

router = APIRouter(prefix="/catalog", tags=["catalog"])


class DatasetResponse(BaseModel):
    id: int
    connector_id: int
    external_id: str
    name: str
    description: Optional[str]
    category: Optional[str]
    subcategory: Optional[str]
    format: Optional[str]
    period_type: Optional[str]
    territorial_level: Optional[str]
    variables: list
    size_bytes: int
    checksum_sha256: str
    download_url: Optional[str]
    access_type: Optional[str]
    license: Optional[str]
    update_frequency: Optional[str]
    last_updated_at: Optional[str]
    metadata: dict


class ResourceResponse(BaseModel):
    id: int
    dataset_id: int
    resource_id: str
    name: str
    format: Optional[str]
    size_bytes: int
    checksum_sha256: str
    download_url: Optional[str]
    path_in_archive: Optional[str]
    period: Optional[str]
    variables: list
    schema_definition: dict
    metadata: dict


class DiscoveryRequest(BaseModel):
    source: Optional[str] = None
    persist: bool = False


class DiscoveryResponse(BaseModel):
    datasets: list[dict]
    resources: list[dict]
    errors: list[dict]


@router.get("/connectors", summary="List all connectors")
async def list_connectors(
    source: Optional[str] = Query(None, description="Filter by source"),
    db: AsyncSession = Depends(get_db),
    _: None = Depends(require_scopes(["catalog:read"]))
):
    connectors = get_by_source(source) if source else all_connectors()
    return [
        {
            "connector_id": c.config.connector_id,
            "name": c.config.name,
            "source": c.config.source,
            "kind": c.config.kind,
            "base_url": c.config.base_url,
            "supported_datasets": c.config.supported_datasets,
            "rate_limit_rpm": c.config.rate_limit_rpm,
            "timeout_seconds": c.config.timeout_seconds,
            "license": c.config.license,
            "health_status": c.config.health_status,
            "metadata": c.config.metadata
        }
        for c in connectors
    ]


@router.post("/discover", response_model=DiscoveryResponse, summary="Discover datasets from connectors")
async def discover_datasets(
    request: DiscoveryRequest,
    db: AsyncSession = Depends(get_db),
    _: None = Depends(require_scopes(["catalog:discover"]))
):
    result = await discovery_engine.discover_all(request.source)

    if request.persist:
        stats = await discovery_engine.persist_discovery(result)
        result["persist_stats"] = stats

    return result


@router.post("/discover/{connector_id}", response_model=DiscoveryResponse, summary="Discover datasets from specific connector")
async def discover_connector_datasets(
    connector_id: str,
    persist: bool = Query(False),
    db: AsyncSession = Depends(get_db),
    _: None = Depends(require_scopes(["catalog:discover"]))
):
    result = await discovery_engine.discover_connector(connector_id)

    if persist:
        stats = await discovery_engine.persist_discovery(result)
        result["persist_stats"] = stats

    return result


@router.get("/datasets", summary="List cataloged datasets")
async def list_datasets(
    connector_id: Optional[str] = Query(None),
    category: Optional[str] = Query(None),
    subcategory: Optional[str] = Query(None),
    limit: int = Query(100, le=500),
    offset: int = Query(0, ge=0),
    db: AsyncSession = Depends(get_db),
    _: None = Depends(require_scopes(["catalog:read"]))
):
    datasets = await dataset_registry.list_datasets(
        connector_id=connector_id,
        category=category,
        subcategory=subcategory,
        limit=limit,
        offset=offset
    )
    return datasets


@router.get("/datasets/search", summary="Search datasets")
async def search_datasets(
    q: str = Query(..., description="Search query"),
    limit: int = Query(20, le=100),
    db: AsyncSession = Depends(get_db),
    _: None = Depends(require_scopes(["catalog:read"]))
):
    datasets = await dataset_registry.search_datasets(q, limit)
    return datasets


@router.get("/datasets/{dataset_id}", summary="Get dataset details")
async def get_dataset(
    dataset_id: int,
    db: AsyncSession = Depends(get_db),
    _: None = Depends(require_scopes(["catalog:read"]))
):
    dataset = await dataset_registry.get_dataset(dataset_id)
    if not dataset:
        raise HTTPException(status_code=404, detail="Dataset not found")
    return dataset


@router.get("/datasets/{dataset_id}/resources", summary="Get dataset resources")
async def get_dataset_resources(
    dataset_id: int,
    db: AsyncSession = Depends(get_db),
    _: None = Depends(require_scopes(["catalog:read"]))
):
    resources = await dataset_registry.get_resources(dataset_id)
    return resources


@router.post("/process/{resource_id}", summary="Process a dataset resource")
async def process_resource(
    resource_id: int,
    dataset_id: int = Query(...),
    resume: bool = Query(True),
    db: AsyncSession = Depends(get_db),
    _: None = Depends(require_scopes(["catalog:process"]))
):
    resources = await dataset_registry.get_resources(dataset_id)
    res = next((r for r in resources if r["id"] == resource_id), None)
    if not res:
        raise HTTPException(status_code=404, detail="Resource not found")

    result = await large_dataset_processor.process_resource(
        resource_id=resource_id,
        dataset_id=dataset_id,
        download_url=res["download_url"],
        format=res["format"],
        compression=res.get("compression", "none"),
        resume_from_checkpoint=resume
    )

    return {
        "success": result.success,
        "rows_processed": result.rows_processed,
        "rows_failed": result.rows_failed,
        "bytes_processed": result.bytes_processed,
        "checksum": result.checksum,
        "output_path": result.output_path,
        "error": result.error
    }


@router.post("/schema/evolution", summary="Detect schema evolution")
async def detect_schema_evolution(
    dataset_id: int,
    new_schema: dict,
    new_version: str,
    auto_apply: bool = Query(False),
    db: AsyncSession = Depends(get_db),
    _: None = Depends(require_scopes(["catalog:schema"]))
):
    result = await schema_evolution_engine.detect_changes(dataset_id, new_schema, new_version)

    if auto_apply:
        await schema_evolution_engine.apply_evolution(result, auto_apply=True)

    return {
        "dataset_id": result.dataset_id,
        "from_version": result.from_version,
        "to_version": result.to_version,
        "changes": [
            {
                "column": c.column_name,
                "type": c.change_type,
                "old_type": c.old_type,
                "new_type": c.new_type,
                "description": c.description
            }
            for c in result.changes
        ],
        "is_compatible": result.is_compatible,
        "migration_sql": result.migration_sql
    }


@router.get("/schema/evolution/{dataset_id}", summary="Get schema evolution history")
async def get_schema_evolution(
    dataset_id: int,
    db: AsyncSession = Depends(get_db),
    _: None = Depends(require_scopes(["catalog:read"]))
):
    async with db:
        result = await db.execute(text("""
            SELECT * FROM catalog.schema_evolution
            WHERE dataset_id = :id
            ORDER BY applied_at DESC
        """), {"id": dataset_id})
        return [dict(row._mapping) for row in result]


@router.get("/quarantine", summary="List quarantined items")
async def list_quarantine(
    dataset_id: Optional[int] = Query(None),
    limit: int = Query(50, le=200),
    db: AsyncSession = Depends(get_db),
    _: None = Depends(require_scopes(["catalog:read"]))
):
    async with db:
        q = "SELECT * FROM catalog.quarantine WHERE 1=1"
        params = {"limit": limit}
        if dataset_id:
            q += " AND dataset_id = :dataset_id"
            params["dataset_id"] = dataset_id
        q += " ORDER BY detected_at DESC LIMIT :limit"
        result = await db.execute(text(q), params)
        return [dict(row._mapping) for row in result]


@router.post("/quarantine/{quarantine_id}/resolve", summary="Resolve quarantine item")
async def resolve_quarantine(
    quarantine_id: int,
    resolution: str = Query(..., description="fixed, ignored, rejected"),
    resolved_by: str = Query(...),
    db: AsyncSession = Depends(get_db),
    _: None = Depends(require_scopes(["catalog:quarantine"]))
):
    async with db:
        await db.execute(text("""
            UPDATE catalog.quarantine
            SET resolved_at = now(), resolved_by = :by, resolution = :res
            WHERE id = :id
        """), {"id": quarantine_id, "by": resolved_by, "res": resolution})
        await db.commit()
    return {"success": True}