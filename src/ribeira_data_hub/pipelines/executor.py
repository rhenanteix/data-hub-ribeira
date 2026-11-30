import asyncio
import hashlib
import json
from datetime import datetime
from typing import Any, Dict, List, Optional
from uuid import uuid4

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from .schemas import PipelineConfig, PipelineRun as PipelineRunSchema, PipelineStatus, PipelineRetryPolicy
from .context import PipelineContext
from .exceptions import (
    PipelineError,
    PipelineExecutionError,
    ConcurrencyLockError,
    PipelineValidationError,
)
from .registry import get_pipeline_registry
from .models import PipelineRun, PipelineTaskRun, PipelineCheckpoint
from ..core.database import SessionLocal
from ..storage.service import get_storage_service


class PipelineExecutor:
    def __init__(self):
        self.registry = get_pipeline_registry()
        self.storage = get_storage_service()

    async def _acquire_lock(self, session: AsyncSession, lock_key: str, timeout: int = 3600) -> bool:
        # Use a simple row-level lock via a lock table
        result = await session.execute(
            text("""
                INSERT INTO ops.pipeline_locks (lock_key, acquired_at)
                VALUES (:key, now())
                ON CONFLICT (lock_key) DO UPDATE SET acquired_at = now()
                WHERE ops.pipeline_locks.acquired_at < now() - interval '1 hour'
                RETURNING lock_key
            """),
            {"key": lock_key},
        )
        return result.scalar() is not None

    async def _release_lock(self, session: AsyncSession, lock_key: str):
        await session.execute(
            text("DELETE FROM ops.pipeline_locks WHERE lock_key = :key"),
            {"key": lock_key},
        )

    def _generate_run_identity(
        self, pipeline_code: str, territory_codes: List[str], reference_period: Optional[str], dataset: Optional[str] = None, layer: Optional[str] = None
    ) -> str:
        parts = [pipeline_code]
        if layer:
            parts.append(layer)
        if territory_codes:
            parts.append(",".join(sorted(territory_codes)))
        if reference_period:
            parts.append(reference_period)
        if dataset:
            parts.append(dataset)
        identity = "|".join(parts)
        return hashlib.sha256(identity.encode()).hexdigest()[:32]

    async def execute(
        self,
        pipeline_code: str,
        territory_codes: Optional[List[str]] = None,
        reference_period: Optional[str] = None,
        parameters: Optional[Dict[str, Any]] = None,
        dataset: Optional[str] = None,
        prefect_run_id: Optional[str] = None,
        layer: Optional[str] = None,
    ) -> PipelineRun:
        print(f"DEBUG executor: execute() called with pipeline_code={pipeline_code}, layer={layer}")
        config = self.registry.get_enabled(pipeline_code)
        territory_codes = self.registry.validate_territory_scope(pipeline_code, territory_codes or config.territory_scope)

        if not territory_codes and config.territory_scope:
            territory_codes = config.territory_scope

        run_identity = self._generate_run_identity(pipeline_code, territory_codes, reference_period, dataset, layer)

        await self.registry.sync_to_database()

        async with SessionLocal() as session:
            print(f"DEBUG executor: Starting execute for {pipeline_code}")
            existing = await session.execute(
                select(PipelineRun).where(
                    PipelineRun.pipeline_code == pipeline_code,
                    PipelineRun.checksum == run_identity,
                    PipelineRun.status.in_([PipelineStatus.RUNNING, PipelineStatus.SUCCESS]),
                )
            )
            existing_run = existing.scalars().first()
            if existing_run:
                print(f"DEBUG executor: Duplicate found, existing_run.id={existing_run.id}")
                raise PipelineExecutionError(
                    f"Pipeline {pipeline_code} with same identity already executed successfully",
                    pipeline_code=pipeline_code,
                    details={"existing_run_id": existing_run.id, "identity": run_identity},
                )

            lock_key = f"pipeline:{pipeline_code}:{run_identity}"
            if not await self._acquire_lock(session, lock_key, config.timeout_seconds):
                raise ConcurrencyLockError(
                    f"Could not acquire lock for pipeline {pipeline_code}",
                    pipeline_code=pipeline_code,
                )

            try:
                run = PipelineRun(
                    pipeline_code=pipeline_code,
                    prefect_run_id=prefect_run_id,
                    status=PipelineStatus.RUNNING.value,
                    started_at=datetime.utcnow(),
                    parameters=parameters or {},
                    territory_codes=territory_codes,
                    reference_period=reference_period,
                    checksum=run_identity,
                    version=config.version,
                )
                session.add(run)
                await session.flush()
                print(f"DEBUG executor: Created run with id={run.id}")

                run_schema = PipelineRunSchema(
                    id=run.id,
                    pipeline_code=pipeline_code,
                    prefect_run_id=prefect_run_id,
                    status=PipelineStatus.RUNNING,
                    started_at=run.started_at,
                    parameters=parameters or {},
                    territory_codes=territory_codes,
                    reference_period=reference_period,
                    checksum=run_identity,
                    version=config.version,
                )

                context = PipelineContext(
                    pipeline_code=pipeline_code,
                    pipeline_config=config,
                    run=run_schema,
                    parameters=parameters or {},
                    territory_codes=territory_codes,
                    reference_period=reference_period,
                    bronze_snapshot_id=parameters.get('bronze_snapshot_id') if parameters else None,
                    bronze_object_key=parameters.get('bronze_object_key') if parameters else None,
                    silver_version=parameters.get('silver_version') if parameters else None,
                    gold_version=parameters.get('gold_version') if parameters else None,
                )

                print(f"DEBUG executor: Calling _execute_pipeline")
                await self._execute_pipeline(context, session)
                print(f"DEBUG executor: _execute_pipeline completed")

                # Update SQLAlchemy model from context before commit
                run.records_received = context.records_received
                run.records_processed = context.records_processed
                run.records_inserted = context.records_inserted
                run.records_updated = context.records_updated
                run.records_ignored = context.records_ignored
                run.records_invalid = context.records_invalid
                run.bytes_downloaded = context.bytes_downloaded
                if context.has_errors():
                    run.error_details = {"errors": context.errors}
                run.status = context.run.status.value
                run.finished_at = context.run.finished_at
                print(f"DEBUG executor: Updated run from context, status={run.status}, records_received={run.records_received}")

                await session.commit()
                await session.refresh(run)
                print(f"DEBUG executor: Committed, run.status={run.status}")
                run_schema.id = run.id
                run_schema.status = PipelineStatus(run.status)
                run_schema.finished_at = run.finished_at
                run_schema.records_received = run.records_received
                run_schema.records_processed = run.records_processed
                run_schema.records_inserted = run.records_inserted
                run_schema.records_updated = run.records_updated
                run_schema.records_ignored = run.records_ignored
                run_schema.records_invalid = run.records_invalid
                run_schema.bytes_downloaded = run.bytes_downloaded
                run_schema.error_details = run.error_details
                return run_schema
            except Exception as e:
                await session.rollback()
                if isinstance(e, PipelineError):
                    raise
                raise PipelineExecutionError(
                    f"Pipeline execution failed: {e}",
                    pipeline_code=pipeline_code,
                    details={"error": str(e)},
                ) from e
            finally:
                await self._release_lock(session, lock_key)

    async def _execute_pipeline(self, context: PipelineContext, session: AsyncSession):
        raise NotImplementedError("Subclasses must implement _execute_pipeline")

    async def create_task_run(
        self,
        session: AsyncSession,
        pipeline_run_id: int,
        task_name: str,
    ) -> PipelineTaskRun:
        task_run = PipelineTaskRun(
            pipeline_run_id=pipeline_run_id,
            task_name=task_name,
            status=PipelineStatus.RUNNING,
            started_at=datetime.utcnow(),
        )
        session.add(task_run)
        await session.flush()
        return task_run

    async def complete_task_run(
        self,
        session: AsyncSession,
        task_run: PipelineTaskRun,
        status: PipelineStatus,
        records_processed: int = 0,
        records_output: int = 0,
        error_details: Optional[Dict[str, Any]] = None,
        input_checksum: Optional[str] = None,
        output_checksum: Optional[str] = None,
    ):
        task_run.status = status
        task_run.finished_at = datetime.utcnow()
        task_run.records_processed = records_processed
        task_run.records_output = records_output
        task_run.error_details = error_details
        task_run.input_checksum = input_checksum
        task_run.output_checksum = output_checksum
        await session.flush()

    async def save_checkpoint(
        self,
        session: AsyncSession,
        pipeline_run_id: int,
        task_name: str,
        checkpoint_key: str,
        checkpoint_data: Dict[str, Any],
    ):
        from .models import PipelineCheckpoint as SACheckpoint
        checkpoint = SACheckpoint(
            pipeline_run_id=pipeline_run_id,
            task_name=task_name,
            checkpoint_key=checkpoint_key,
            checkpoint_data=checkpoint_data,
        )
        session.add(checkpoint)
        await session.flush()

    async def get_latest_checkpoint(
        self,
        session: AsyncSession,
        pipeline_code: str,
        task_name: str,
        checkpoint_key: str,
    ) -> Optional[Dict[str, Any]]:
        from .models import PipelineCheckpoint as SACheckpoint, PipelineRun as SARun
        result = await session.execute(
            select(SACheckpoint.checkpoint_data)
            .join(SARun)
            .where(
                SARun.pipeline_code == pipeline_code,
                SACheckpoint.task_name == task_name,
                SACheckpoint.checkpoint_key == checkpoint_key,
            )
            .order_by(SACheckpoint.created_at.desc())
            .limit(1)
        )
        row = result.first()
        return row[0] if row else None


_executor: Optional[PipelineExecutor] = None


def get_pipeline_executor() -> PipelineExecutor:
    global _executor
    if _executor is None:
        _executor = PipelineExecutor()
    return _executor