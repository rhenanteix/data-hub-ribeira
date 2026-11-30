from datetime import datetime
from typing import Any
from uuid import uuid4

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..core.database import SessionLocal


async def create_external_source(
    name: str,
    source_type: str,
    base_url: str,
    config: dict = {},
    auth_config: dict = {},
    schedule_cron: str | None = None,
    is_active: bool = True,
) -> int:
    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                INSERT INTO integration.external_sources
                (name, code, base_url, config, auth_config, schedule_cron, is_active)
                VALUES (:name, :code, :base_url, :config, :auth_config, :schedule_cron, :is_active)
                RETURNING id
            """),
            {
                "name": name,
                "code": source_type,
                "base_url": base_url,
                "config": config,
                "auth_config": auth_config,
                "schedule_cron": schedule_cron,
                "is_active": is_active,
            },
        )
        await session.commit()
        return result.scalar()


async def list_external_sources(
    is_active: bool | None = None,
    source_type: str | None = None,
    limit: int = 50,
    offset: int = 0,
) -> list[dict[str, Any]]:
    conditions = []
    params = {"limit": limit, "offset": offset}

    if is_active is not None:
        conditions.append("is_active = :is_active")
        params["is_active"] = is_active
    if source_type:
        conditions.append("code = :source_type")
        params["source_type"] = source_type

    where_clause = "WHERE " + " AND ".join(conditions) if conditions else ""

    async with SessionLocal() as session:
        result = await session.execute(
            text(f"""
                SELECT * FROM integration.external_sources
                {where_clause}
                ORDER BY created_at DESC
                LIMIT :limit OFFSET :offset
            """),
            params,
        )
        return [dict(row._mapping) for row in result]


async def get_external_source(source_id: int) -> dict[str, Any] | None:
    async with SessionLocal() as session:
        result = await session.execute(
            text("SELECT * FROM integration.external_sources WHERE id = :id"),
            {"id": source_id},
        )
        row = result.first()
        return dict(row._mapping) if row else None


async def update_external_source(
    source_id: int,
    name: str,
    source_type: str,
    base_url: str,
    config: dict,
    auth_config: dict,
    schedule_cron: str | None,
    is_active: bool,
) -> bool:
    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                UPDATE integration.external_sources
                SET name = :name, code = :source_type, base_url = :base_url,
                    config = :config, auth_config = :auth_config, schedule_cron = :schedule_cron,
                    is_active = :is_active, updated_at = now()
                WHERE id = :id
            """),
            {
                "id": source_id,
                "name": name,
                "source_type": source_type,
                "base_url": base_url,
                "config": config,
                "auth_config": auth_config,
                "schedule_cron": schedule_cron,
                "is_active": is_active,
            },
        )
        await session.commit()
        return result.rowcount > 0


async def delete_external_source(source_id: int) -> bool:
    async with SessionLocal() as session:
        result = await session.execute(
            text("DELETE FROM integration.external_sources WHERE id = :id"),
            {"id": source_id},
        )
        await session.commit()
        return result.rowcount > 0


async def create_sync_job(
    name: str,
    external_source_id: int,
    sync_type: str = "full",
    config: dict = {},
    schedule_cron: str | None = None,
) -> int:
    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                INSERT INTO integration.sync_jobs
                (name, source_id, sync_type, config, schedule_cron, is_active)
                VALUES (:name, :source_id, :sync_type, :config, :schedule_cron, true)
                RETURNING id
            """),
            {
                "name": name,
                "source_id": external_source_id,
                "sync_type": sync_type,
                "config": config,
                "schedule_cron": schedule_cron,
            },
        )
        await session.commit()
        return result.scalar()


async def list_sync_jobs(
    external_source_id: int | None = None,
    is_active: bool | None = None,
    limit: int = 50,
    offset: int = 0,
) -> list[dict[str, Any]]:
    conditions = []
    params = {"limit": limit, "offset": offset}

    if external_source_id:
        conditions.append("source_id = :external_source_id")
        params["external_source_id"] = external_source_id
    if is_active is not None:
        conditions.append("is_active = :is_active")
        params["is_active"] = is_active

    where_clause = "WHERE " + " AND ".join(conditions) if conditions else ""

    async with SessionLocal() as session:
        result = await session.execute(
            text(f"""
                SELECT * FROM integration.sync_jobs
                {where_clause}
                ORDER BY created_at DESC
                LIMIT :limit OFFSET :offset
            """),
            params,
        )
        return [dict(row._mapping) for row in result]


async def get_sync_job(job_id: int) -> dict[str, Any] | None:
    async with SessionLocal() as session:
        result = await session.execute(
            text("SELECT * FROM integration.sync_jobs WHERE id = :id"),
            {"id": job_id},
        )
        row = result.first()
        return dict(row._mapping) if row else None


async def run_sync_job(job_id: int, config_override: dict = {}) -> dict[str, Any] | None:
    job = await get_sync_job(job_id)
    if not job:
        return None

    source = await get_external_source(job["source_id"])
    if not source:
        return None

    run_id = str(uuid4())
    started_at = datetime.utcnow()
    status = "running"
    records_processed = 0
    records_created = 0
    records_updated = 0
    records_failed = 0
    error_message = None

    async with SessionLocal() as session:
        await session.execute(
            text("""
                INSERT INTO integration.sync_runs
                (id, sync_job_id, status, started_at, config_snapshot)
                VALUES (:id, :job_id, :status, :started_at, :config)
            """),
            {
                "id": run_id,
                "job_id": job_id,
                "status": status,
                "started_at": started_at,
                "config": {**job.get("config", {}), **config_override},
            },
        )
        await session.commit()

    try:
        merged_config = {**job.get("config", {}), **config_override}
        result = await _execute_sync(source, job, merged_config)

        completed_at = datetime.utcnow()
        records_processed = result.get("processed", 0)
        records_created = result.get("created", 0)
        records_updated = result.get("updated", 0)
        records_failed = result.get("failed", 0)
        status = "success" if records_failed == 0 else "partial_failure"

    except Exception as e:
        completed_at = datetime.utcnow()
        error_message = str(e)
        status = "failed"

    async with SessionLocal() as session:
        await session.execute(
            text("""
                UPDATE integration.sync_runs
                SET status = :status, completed_at = :completed_at,
                    records_processed = :processed, records_created = :created,
                    records_updated = :updated, records_failed = :failed,
                    error_message = :error
                WHERE id = :id
            """),
            {
                "id": run_id,
                "status": status,
                "completed_at": completed_at,
                "processed": records_processed,
                "created": records_created,
                "updated": records_updated,
                "failed": records_failed,
                "error": error_message,
            },
        )

        await session.execute(
            text("""
                UPDATE integration.sync_jobs
                SET last_run_at = :completed_at, last_run_status = :status, updated_at = now()
                WHERE id = :job_id
            """),
            {
                "job_id": job_id,
                "completed_at": completed_at,
                "status": status,
            },
        )
        await session.commit()

    return {
        "id": run_id,
        "sync_job_id": job_id,
        "status": status,
        "started_at": started_at,
        "completed_at": completed_at,
        "records_processed": records_processed,
        "records_created": records_created,
        "records_updated": records_updated,
        "records_failed": records_failed,
        "error_message": error_message,
    }


async def get_sync_runs(
    job_id: int,
    status: str | None = None,
    limit: int = 50,
    offset: int = 0,
) -> list[dict[str, Any]]:
    conditions = ["sync_job_id = :job_id"]
    params = {"job_id": job_id, "limit": limit, "offset": offset}

    if status:
        conditions.append("status = :status")
        params["status"] = status

    where_clause = "WHERE " + " AND ".join(conditions)

    async with SessionLocal() as session:
        result = await session.execute(
            text(f"""
                SELECT * FROM integration.sync_runs
                {where_clause}
                ORDER BY started_at DESC
                LIMIT :limit OFFSET :offset
            """),
            params,
        )
        return [dict(row._mapping) for row in result]


async def _execute_sync(
    source: dict[str, Any],
    job: dict[str, Any],
    config: dict[str, Any],
) -> dict[str, int]:
    source_type = source["source_type"]
    base_url = source["base_url"]
    auth_config = source.get("auth_config", {})

    if source_type == "ibge":
        return await _sync_ibge(source, job, config, base_url, auth_config)
    elif source_type == "http":
        return await _sync_http(source, job, config, base_url, auth_config)
    else:
        return {"processed": 0, "created": 0, "updated": 0, "failed": 0}


async def _sync_ibge(
    source: dict[str, Any],
    job: dict[str, Any],
    config: dict[str, Any],
    base_url: str,
    auth_config: dict[str, Any],
) -> dict[str, int]:
    import httpx

    async with httpx.AsyncClient(timeout=30.0) as client:
        if job["sync_type"] == "municipalities":
            url = f"{base_url}/localidades/v1/municipios"
            response = await client.get(url)
            response.raise_for_status()
            data = response.json()

            processed = 0
            created = 0
            updated = 0

            async with SessionLocal() as session:
                for item in data:
                    code = str(item.get("id", ""))
                    name = item.get("nome", "")
                    if not code or not name:
                        continue

                    processed += 1

                    existing = await session.execute(
                        text("SELECT id FROM bronze.municipalities WHERE code = :code"),
                        {"code": code},
                    )
                    row = existing.first()

                    if row:
                        await session.execute(
                            text("""
                                UPDATE bronze.municipalities
                                SET name = :name, updated_at = now()
                                WHERE code = :code
                            """),
                            {"code": code, "name": name},
                        )
                        updated += 1
                    else:
                        await session.execute(
                            text("""
                                INSERT INTO bronze.municipalities (code, name, source_system, source_url, payload)
                                VALUES (:code, :name, 'ibge', :url, :payload)
                            """),
                            {"code": code, "name": name, "url": url, "payload": item},
                        )
                        created += 1

                await session.commit()

            return {"processed": processed, "created": created, "updated": updated, "failed": 0}

    return {"processed": 0, "created": 0, "updated": 0, "failed": 0}


async def _sync_http(
    source: dict[str, Any],
    job: dict[str, Any],
    config: dict[str, Any],
    base_url: str,
    auth_config: dict[str, Any],
) -> dict[str, int]:
    return {"processed": 0, "created": 0, "updated": 0, "failed": 0}