from prefect import task
from typing import Any, Dict, List, Optional

from ..pipelines.bronze import bronze_pipeline
from ..pipelines.silver import silver_pipeline
from ..pipelines.gold import gold_pipeline
from ..pipelines.schemas import PipelineStatus


@task(name="collect-bronze", retries=2, retry_delay_seconds=60, timeout_seconds=3600)
async def collect_bronze_task(
    pipeline_code: str,
    territory_codes: Optional[List[str]] = None,
    reference_period: Optional[str] = None,
    parameters: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    context = await bronze_pipeline.execute(
        pipeline_code=pipeline_code,
        territory_codes=territory_codes,
        reference_period=reference_period,
        parameters=parameters,
    )
    return {
        "run_id": context.run.id,
        "status": context.run.status.value,
        "records_received": context.records_received,
        "bronze_snapshot_id": context.bronze_snapshot_id,
        "bronze_object_key": context.bronze_object_key,
        "bronze_checksum": context.bronze_checksum,
    }


@task(name="transform-silver", retries=2, retry_delay_seconds=60, timeout_seconds=3600)
async def transform_silver_task(
    pipeline_code: str,
    territory_codes: Optional[List[str]] = None,
    reference_period: Optional[str] = None,
    parameters: Optional[Dict[str, Any]] = None,
    bronze_snapshot_id: Optional[int] = None,
) -> Dict[str, Any]:
    context = await silver_pipeline.execute(
        pipeline_code=pipeline_code,
        territory_codes=territory_codes,
        reference_period=reference_period,
        parameters=parameters,
    )
    return {
        "run_id": context.run.id,
        "status": context.run.status.value,
        "records_processed": context.records_processed,
        "records_inserted": context.records_inserted,
        "records_updated": context.records_updated,
        "silver_version": context.silver_version,
    }


@task(name="consolidate-gold", retries=1, retry_delay_seconds=60, timeout_seconds=1800)
async def consolidate_gold_task(
    territory_codes: Optional[List[str]] = None,
    reference_period: Optional[str] = None,
    parameters: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    context = await gold_pipeline.execute(
        pipeline_code="gold-consolidation",
        territory_codes=territory_codes,
        reference_period=reference_period,
        parameters=parameters,
    )
    return {
        "run_id": context.run.id,
        "status": context.run.status.value,
        "records_inserted": context.records_inserted,
        "gold_version": context.gold_version,
    }


@task(name="check-freshness", retries=1, retry_delay_seconds=30, timeout_seconds=900)
async def check_freshness_task(
    territory_codes: Optional[List[str]] = None,
) -> Dict[str, Any]:
    from ..monitoring.freshness import check_all_freshness
    results = await check_all_freshness(territory_codes or ["3542602", "3514809"])
    return {
        "checked": len(results),
        "results": results,
    }


@task(name="backfill-historical", retries=1, retry_delay_seconds=120, timeout_seconds=7200)
async def backfill_historical_task(
    source: str,
    indicator: str,
    municipalities: List[str],
    start_period: str,
    end_period: str,
    batch_size: int = 5,
) -> Dict[str, Any]:
    from ..orchestration.flows import historical_backfill_flow
    return await historical_backfill_flow(
        source=source,
        indicator=indicator,
        municipalities=municipalities,
        start_period=start_period,
        end_period=end_period,
        batch_size=batch_size,
    )


@task(name="reprocess-snapshot", retries=1, retry_delay_seconds=60, timeout_seconds=3600)
async def reprocess_snapshot_task(
    snapshot_id: int,
    dry_run: bool = False,
    force: bool = False,
) -> Dict[str, Any]:
    from ..orchestration.flows import snapshot_reprocessing_flow
    return await snapshot_reprocessing_flow(
        snapshot_id=snapshot_id,
        dry_run=dry_run,
        force=force,
    )