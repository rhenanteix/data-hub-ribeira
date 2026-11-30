from datetime import datetime
from typing import Any, Dict, List

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from ..core.database import SessionLocal
from ..storage.service import get_storage_service


async def reconcile_pipeline_runs() -> Dict[str, Any]:
    results = {
        "orphaned_runs": [],
        "inconsistent_runs": [],
        "fixed_runs": 0,
    }

    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                SELECT id, pipeline_code, status, started_at, finished_at
                FROM ops.pipeline_runs
                WHERE status = 'running' AND started_at < NOW() - INTERVAL '2 hours'
            """)
        )

        for row in result:
            results["orphaned_runs"].append({
                "run_id": row.id,
                "pipeline_code": row.pipeline_code,
                "status": row.status,
                "started_at": row.started_at.isoformat() if row.started_at else None,
            })

            await session.execute(
                text("""
                    UPDATE ops.pipeline_runs
                    SET status = 'failed', finished_at = NOW(), error_details = :err
                    WHERE id = :id
                """),
                {
                    "id": row.id,
                    "err": {"message": "Run marked as failed due to timeout/reconciliation", "reconciled_at": datetime.utcnow().isoformat()},
                },
            )
            results["fixed_runs"] += 1

        await session.commit()

    return results


async def reconcile_storage_objects() -> Dict[str, Any]:
    storage = get_storage_service()
    results = {
        "orphaned_objects": [],
        "missing_objects": [],
        "verified_objects": 0,
        "mismatched_checksums": 0,
    }

    async with SessionLocal() as session:
        result = await session.execute(
            text("SELECT id, bucket, object_key, checksum, size_bytes FROM bronze.storage_objects WHERE persistence_state = 'completed'")
        )

        for row in result:
            exists = await storage.exists(row.object_key, bucket=row.bucket)
            if not exists:
                results["missing_objects"].append({
                    "object_id": row.id,
                    "bucket": row.bucket,
                    "object_key": row.object_key,
                    "expected_checksum": row.checksum,
                })
            else:
                head = await storage.head_object(row.object_key, bucket=row.bucket)
                if head and head.checksum != row.checksum:
                    results["mismatched_checksums"] += 1
                    results["orphaned_objects"].append({
                        "object_id": row.id,
                        "bucket": row.bucket,
                        "object_key": row.object_key,
                        "db_checksum": row.checksum,
                        "storage_checksum": head.checksum,
                    })
                else:
                    results["verified_objects"] += 1

    return results