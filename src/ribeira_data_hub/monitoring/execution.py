from datetime import datetime
from typing import Any, Dict, List, Optional

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from ..core.database import SessionLocal
from ..pipelines.schemas import PipelineRun, PipelineTaskRun, PipelineStatus


async def get_execution_history(
    pipeline_code: Optional[str] = None,
    limit: int = 20,
    offset: int = 0,
) -> List[Dict[str, Any]]:
    async with SessionLocal() as session:
        query = """
            SELECT id, pipeline_code, prefect_run_id, status, started_at, finished_at,
                   territory_codes, reference_period, records_received, records_processed,
                   records_inserted, records_updated, records_ignored, records_invalid,
                   bytes_downloaded, error_details, version
            FROM ops.pipeline_runs
            WHERE 1=1
        """
        params = {}
        if pipeline_code:
            query += " AND pipeline_code = :pipeline_code"
            params["pipeline_code"] = pipeline_code
        query += " ORDER BY started_at DESC LIMIT :limit OFFSET :offset"
        params["limit"] = limit
        params["offset"] = offset

        result = await session.execute(text(query), params)
        return [dict(row._mapping) for row in result]


async def get_pipeline_run_details(run_id: int) -> Optional[Dict[str, Any]]:
    async with SessionLocal() as session:
        run_result = await session.execute(
            text("SELECT * FROM ops.pipeline_runs WHERE id = :id"),
            {"id": run_id},
        )
        run = run_result.first()
        if not run:
            return None

        task_result = await session.execute(
            text("SELECT * FROM ops.pipeline_task_runs WHERE pipeline_run_id = :id ORDER BY started_at"),
            {"id": run_id},
        )
        tasks = [dict(row._mapping) for row in task_result]

        return {
            "run": dict(run._mapping),
            "tasks": tasks,
        }


async def get_pipeline_run_status(run_id: int) -> Optional[Dict[str, Any]]:
    async with SessionLocal() as session:
        result = await session.execute(
            text("SELECT id, pipeline_code, status, started_at, finished_at, error_details FROM ops.pipeline_runs WHERE id = :id"),
            {"id": run_id},
        )
        row = result.first()
        if not row:
            return None
        return dict(row._mapping)


async def get_recent_failures(limit: int = 10) -> List[Dict[str, Any]]:
    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                SELECT id, pipeline_code, status, started_at, finished_at, error_details
                FROM ops.pipeline_runs
                WHERE status IN ('failed', 'partial_success')
                ORDER BY started_at DESC
                LIMIT :limit
            """),
            {"limit": limit},
        )
        return [dict(row._mapping) for row in result]


async def get_concurrency_status() -> Dict[str, Any]:
    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                SELECT pipeline_code, COUNT(*) as running_count
                FROM ops.pipeline_runs
                WHERE status = 'running'
                GROUP BY pipeline_code
            """)
        )
        return {row.pipeline_code: row.running_count for row in result}