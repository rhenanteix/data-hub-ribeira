from typing import Optional
from fastapi import APIRouter, Query, Depends, HTTPException, Body
from pydantic import BaseModel
from sqlalchemy import text

from ribeira_data_hub.api.dependencies import get_db, require_scopes

router = APIRouter(prefix="/imports", tags=["imports"])


class ImportJobCreate(BaseModel):
    connector_id: str
    dataset_external_id: str
    resource_id: str
    territory_codes: Optional[list[str]] = None
    year: Optional[int] = None
    parameters: Optional[dict] = None


class ImportJobResponse(BaseModel):
    id: int
    connector_id: str
    dataset_external_id: str
    resource_id: str
    status: str
    rows_processed: int
    rows_failed: int
    bytes_processed: int
    checksum: Optional[str]
    output_path: Optional[str]
    error_message: Optional[str]
    started_at: str
    finished_at: Optional[str]


@router.post("/jobs", response_model=ImportJobResponse, summary="Create import job")
async def create_import_job(
    job: ImportJobCreate,
    db = Depends(get_db),
    _: None = Depends(require_scopes(["imports:write"]))
):
    from ...connectors.registry.registry import get
    from ...catalog.processor import large_dataset_processor
    from ...catalog.discovery import dataset_registry

    connector = get(job.connector_id)
    if not connector:
        raise HTTPException(status_code=404, detail="Connector not found")

    datasets = await dataset_registry.list_datasets(connector_id=job.connector_id)
    dataset = next((d for d in datasets if d["external_id"] == job.dataset_external_id), None)
    if not dataset:
        raise HTTPException(status_code=404, detail="Dataset not found")

    resources = await dataset_registry.get_resources(dataset["id"])
    resource = next((r for r in resources if r["resource_id"] == job.resource_id), None)
    if not resource:
        raise HTTPException(status_code=404, detail="Resource not found")

    async with db:
        result = await db.execute(text("""
            INSERT INTO catalog.import_jobs (connector_id, dataset_id, resource_id, territory_codes, year, parameters, status)
            VALUES (:connector_id, :dataset_id, :resource_id, :territory_codes, :year, :parameters, 'pending')
            RETURNING id
        """), {
            "connector_id": job.connector_id,
            "dataset_id": dataset["id"],
            "resource_id": resource["id"],
            "territory_codes": job.territory_codes,
            "year": job.year,
            "parameters": job.parameters or {}
        })
        job_id = result.first()[0]
        await db.commit()

    return {
        "id": job_id,
        "connector_id": job.connector_id,
        "dataset_external_id": job.dataset_external_id,
        "resource_id": job.resource_id,
        "status": "pending",
        "rows_processed": 0,
        "rows_failed": 0,
        "bytes_processed": 0,
        "checksum": None,
        "output_path": None,
        "error_message": None,
        "started_at": "",
        "finished_at": None
    }


@router.post("/jobs/{job_id}/run", response_model=ImportJobResponse, summary="Run import job")
async def run_import_job(
    job_id: int,
    db = Depends(get_db),
    _: None = Depends(require_scopes(["imports:write"]))
):
    from ...catalog.processor import large_dataset_processor
    from ...catalog.discovery import dataset_registry

    async with db:
        result = await db.execute(text("SELECT * FROM catalog.import_jobs WHERE id = :id"), {"id": job_id})
        job = result.first()
        if not job:
            raise HTTPException(status_code=404, detail="Import job not found")

        resource = await db.execute(text("SELECT * FROM catalog.dataset_resources WHERE id = :id"), {"id": job.resource_id})
        resource = resource.first()

    await db.execute(text("UPDATE catalog.import_jobs SET status = 'running', started_at = now() WHERE id = :id"), {"id": job_id})
    await db.commit()

    try:
        result = await large_dataset_processor.process_resource(
            resource_id=job.resource_id,
            dataset_id=job.dataset_id,
            download_url=resource.download_url,
            format=resource.format,
            compression=resource.get("compression", "none")
        )

        await db.execute(text("""
            UPDATE catalog.import_jobs
            SET status = :status, rows_processed = :rows, rows_failed = :failed,
                bytes_processed = :bytes, checksum = :checksum, output_path = :output,
                finished_at = now(), error_message = :error
            WHERE id = :id
        """), {
            "id": job_id,
            "status": "success" if result.success else "failed",
            "rows": result.rows_processed,
            "failed": result.rows_failed,
            "bytes": result.bytes_processed,
            "checksum": result.checksum,
            "output": result.output_path,
            "error": result.error
        })
        await db.commit()

        return {
            "id": job_id,
            "connector_id": job.connector_id,
            "dataset_external_id": job.dataset_external_id,
            "resource_id": job.resource_id,
            "status": "success" if result.success else "failed",
            "rows_processed": result.rows_processed,
            "rows_failed": result.rows_failed,
            "bytes_processed": result.bytes_processed,
            "checksum": result.checksum,
            "output_path": result.output_path,
            "error_message": result.error,
            "started_at": job.started_at,
            "finished_at": None
        }

    except Exception as e:
        await db.execute(text("""
            UPDATE catalog.import_jobs
            SET status = 'failed', error_message = :error, finished_at = now()
            WHERE id = :id
        """), {"id": job_id, "error": str(e)})
        await db.commit()

        return {
            "id": job_id,
            "connector_id": job.connector_id,
            "dataset_external_id": job.dataset_external_id,
            "resource_id": job.resource_id,
            "status": "failed",
            "rows_processed": 0,
            "rows_failed": 0,
            "bytes_processed": 0,
            "checksum": None,
            "output_path": None,
            "error_message": str(e),
            "started_at": job.started_at,
            "finished_at": None
        }


@router.get("/jobs", summary="List import jobs")
async def list_import_jobs(
    connector_id: Optional[str] = Query(None),
    status: Optional[str] = Query(None),
    limit: int = Query(50, le=200),
    offset: int = Query(0, ge=0),
    db = Depends(get_db),
    _: None = Depends(require_scopes(["imports:read"]))
):
    async with db:
        q = """
            SELECT ij.*, c.connector_id, d.external_id as dataset_external_id, r.resource_id
            FROM catalog.import_jobs ij
            JOIN catalog.connectors c ON c.id = ij.connector_id
            JOIN catalog.datasets d ON d.id = ij.dataset_id
            JOIN catalog.dataset_resources r ON r.id = ij.resource_id
            WHERE 1=1
        """
        params = {"limit": limit, "offset": offset}

        if connector_id:
            q += " AND c.connector_id = :connector_id"
            params["connector_id"] = connector_id

        if status:
            q += " AND ij.status = :status"
            params["status"] = status

        q += " ORDER BY ij.started_at DESC LIMIT :limit OFFSET :offset"
        result = await db.execute(text(q), params)
        return [dict(row._mapping) for row in result]


@router.get("/jobs/{job_id}", summary="Get import job details")
async def get_import_job(
    job_id: int,
    db = Depends(get_db),
    _: None = Depends(require_scopes(["imports:read"]))
):
    async with db:
        result = await db.execute(text("""
            SELECT ij.*, c.connector_id, d.external_id as dataset_external_id, r.resource_id
            FROM catalog.import_jobs ij
            JOIN catalog.connectors c ON c.id = ij.connector_id
            JOIN catalog.datasets d ON d.id = ij.dataset_id
            JOIN catalog.dataset_resources r ON r.id = ij.resource_id
            WHERE ij.id = :id
        """), {"id": job_id})
        job = result.first()
        if not job:
            raise HTTPException(status_code=404, detail="Import job not found")
        return dict(job._mapping)