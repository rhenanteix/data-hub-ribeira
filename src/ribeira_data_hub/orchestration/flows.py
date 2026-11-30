from datetime import datetime
from typing import Any

from prefect import flow, get_run_logger
from prefect.task_runners import SequentialTaskRunner

from ..pipelines.bronze import bronze_pipeline
from ..pipelines.gold import gold_pipeline
from ..pipelines.registry import get_pipeline_registry
from ..pipelines.schemas import PipelineStatus
from ..pipelines.silver import silver_pipeline


@flow(
    name="ibge-localities-flow",
    description="Atualização de municípios e hierarquias territoriais do IBGE",
    task_runner=SequentialTaskRunner(),
    log_prints=True,
)
async def ibge_localities_flow(
    territory_codes: list[str] | None = None,
    reference_period: str | None = None,
    parameters: dict[str, Any] | None = None,
):
    logger = get_run_logger()
    prefect_run_id = str(datetime.utcnow().timestamp())

    registry = get_pipeline_registry()
    config = registry.get_enabled("ibge-localities")

    territory_codes = territory_codes or config.territory_scope

    logger.info(f"Starting ibge-localities-flow for territories: {territory_codes}")

    bronze_context = await bronze_pipeline.execute(
        pipeline_code="ibge-localities",
        territory_codes=territory_codes,
        reference_period=reference_period,
        parameters=parameters,
        prefect_run_id=prefect_run_id,
    )

    if bronze_context.run.status in (PipelineStatus.SUCCESS, PipelineStatus.PARTIAL_SUCCESS):
        silver_context = await silver_pipeline.execute(
            pipeline_code="ibge-localities",
            territory_codes=territory_codes,
            reference_period=reference_period,
            parameters=parameters,
            prefect_run_id=prefect_run_id,
        )
        logger.info(f"Silver transformation completed: {silver_context.run.status}")

    logger.info("ibge-localities-flow completed")
    return {
        "bronze_run_id": bronze_context.run.id,
        "status": bronze_context.run.status.value,
    }


@flow(
    name="ibge-demography-flow",
    description="Atualização de indicadores demográficos do IBGE",
    task_runner=SequentialTaskRunner(),
    log_prints=True,
)
async def ibge_demography_flow(
    territory_codes: list[str] | None = None,
    reference_period: str | None = None,
    parameters: dict[str, Any] | None = None,
):
    logger = get_run_logger()
    prefect_run_id = str(datetime.utcnow().timestamp())

    registry = get_pipeline_registry()
    config = registry.get_enabled("ibge-demography")

    territory_codes = territory_codes or config.territory_scope

    logger.info(f"Starting ibge-demography-flow for territories: {territory_codes}, period: {reference_period}")

    bronze_context = await bronze_pipeline.execute(
        pipeline_code="ibge-demography",
        territory_codes=territory_codes,
        reference_period=reference_period,
        parameters=parameters,
        prefect_run_id=prefect_run_id,
    )

    if bronze_context.run.status in (PipelineStatus.SUCCESS, PipelineStatus.PARTIAL_SUCCESS):
        silver_context = await silver_pipeline.execute(
            pipeline_code="ibge-demography",
            territory_codes=territory_codes,
            reference_period=reference_period,
            parameters=parameters,
            prefect_run_id=prefect_run_id,
        )
        logger.info(f"Silver transformation completed: {silver_context.run.status}")

    logger.info("ibge-demography-flow completed")
    return {
        "bronze_run_id": bronze_context.run.id,
        "status": bronze_context.run.status.value,
    }


@flow(
    name="ibge-economy-flow",
    description="Atualização de indicadores econômicos do IBGE",
    task_runner=SequentialTaskRunner(),
    log_prints=True,
)
async def ibge_economy_flow(
    territory_codes: list[str] | None = None,
    reference_period: str | None = None,
    parameters: dict[str, Any] | None = None,
):
    logger = get_run_logger()
    prefect_run_id = str(datetime.utcnow().timestamp())

    registry = get_pipeline_registry()
    config = registry.get_enabled("ibge-economy")

    territory_codes = territory_codes or config.territory_scope

    logger.info(f"Starting ibge-economy-flow for territories: {territory_codes}, period: {reference_period}")

    bronze_context = await bronze_pipeline.execute(
        pipeline_code="ibge-economy",
        territory_codes=territory_codes,
        reference_period=reference_period,
        parameters=parameters,
        prefect_run_id=prefect_run_id,
    )

    if bronze_context.run.status in (PipelineStatus.SUCCESS, PipelineStatus.PARTIAL_SUCCESS):
        silver_context = await silver_pipeline.execute(
            pipeline_code="ibge-economy",
            territory_codes=territory_codes,
            reference_period=reference_period,
            parameters=parameters,
            prefect_run_id=prefect_run_id,
        )
        logger.info(f"Silver transformation completed: {silver_context.run.status}")

    logger.info("ibge-economy-flow completed")
    return {
        "bronze_run_id": bronze_context.run.id,
        "status": bronze_context.run.status.value,
    }


@flow(
    name="cadastur-ingestion-flow",
    description="Descoberta e atualização de recursos turísticos oficiais do Cadastur",
    task_runner=SequentialTaskRunner(),
    log_prints=True,
)
async def cadastur_ingestion_flow(
    territory_codes: list[str] | None = None,
    reference_period: str | None = None,
    parameters: dict[str, Any] | None = None,
):
    logger = get_run_logger()
    prefect_run_id = str(datetime.utcnow().timestamp())

    registry = get_pipeline_registry()
    config = registry.get_enabled("cadastur-ingestion")

    territory_codes = territory_codes or config.territory_scope

    logger.info(f"Starting cadastur-ingestion-flow for territories: {territory_codes}")

    bronze_context = await bronze_pipeline.execute(
        pipeline_code="cadastur-ingestion",
        territory_codes=territory_codes,
        reference_period=reference_period,
        parameters=parameters,
        prefect_run_id=prefect_run_id,
    )

    if bronze_context.run.status in (PipelineStatus.SUCCESS, PipelineStatus.PARTIAL_SUCCESS):
        silver_context = await silver_pipeline.execute(
            pipeline_code="cadastur-ingestion",
            territory_codes=territory_codes,
            reference_period=reference_period,
            parameters=parameters,
            prefect_run_id=prefect_run_id,
        )
        logger.info(f"Silver transformation completed: {silver_context.run.status}")

    logger.info("cadastur-ingestion-flow completed")
    return {
        "bronze_run_id": bronze_context.run.id,
        "status": bronze_context.run.status.value,
    }


@flow(
    name="ibge-geospatial-flow",
    description="Coleta e processamento de geometrias municipais e divisões regionais do IBGE",
    task_runner=SequentialTaskRunner(),
    log_prints=True,
)
async def ibge_geospatial_flow(
    territory_codes: list[str] | None = None,
    reference_period: str | None = None,
    parameters: dict[str, Any] | None = None,
):
    logger = get_run_logger()
    prefect_run_id = str(datetime.utcnow().timestamp())

    registry = get_pipeline_registry()
    config = registry.get_enabled("ibge-geospatial")

    territory_codes = territory_codes or config.territory_scope

    logger.info(f"Starting ibge-geospatial-flow for territories: {territory_codes}")

    bronze_context = await bronze_pipeline.execute(
        pipeline_code="ibge-geospatial",
        territory_codes=territory_codes,
        reference_period=reference_period,
        parameters=parameters,
        prefect_run_id=prefect_run_id,
    )

    if bronze_context.run.status in (PipelineStatus.SUCCESS, PipelineStatus.PARTIAL_SUCCESS):
        silver_context = await silver_pipeline.execute(
            pipeline_code="ibge-geospatial",
            territory_codes=territory_codes,
            reference_period=reference_period,
            parameters=parameters,
            prefect_run_id=prefect_run_id,
        )
        logger.info(f"Silver transformation completed: {silver_context.run.status}")

    logger.info("ibge-geospatial-flow completed")
    return {
        "bronze_run_id": bronze_context.run.id,
        "status": bronze_context.run.status.value,
    }


@flow(
    name="gold-consolidation-flow",
    description="Publicação de indicadores consolidados após ingestões bem-sucedidas",
    task_runner=SequentialTaskRunner(),
    log_prints=True,
)
async def gold_consolidation_flow(
    territory_codes: list[str] | None = None,
    reference_period: str | None = None,
    parameters: dict[str, Any] | None = None,
    trigger_pipelines: list[str] | None = None,
):
    logger = get_run_logger()
    prefect_run_id = str(datetime.utcnow().timestamp())

    registry = get_pipeline_registry()
    config = registry.get_enabled("gold-consolidation")

    territory_codes = territory_codes or config.territory_scope

    logger.info(f"Starting gold-consolidation-flow for territories: {territory_codes}")

    gold_context = await gold_pipeline.execute(
        pipeline_code="gold-consolidation",
        territory_codes=territory_codes,
        reference_period=reference_period,
        parameters=parameters,
        prefect_run_id=prefect_run_id,
    )

    logger.info(f"Gold consolidation completed: {gold_context.run.status}")
    return {
        "gold_run_id": gold_context.run.id,
        "status": gold_context.run.status.value,
    }


@flow(
    name="freshness-check-flow",
    description="Identificação de dados desatualizados, fontes sem atualizações e indicadores sem cobertura",
    task_runner=SequentialTaskRunner(),
    log_prints=True,
)
async def freshness_check_flow(
    territory_codes: list[str] | None = None,
    parameters: dict[str, Any] | None = None,
):
    logger = get_run_logger()
    str(datetime.utcnow().timestamp())

    logger.info("Starting freshness-check-flow")

    from ..monitoring.freshness import check_all_freshness
    results = await check_all_freshness(territory_codes or ["3542602", "3514809"])

    logger.info(f"Freshness check completed: {len(results)} datasets checked")
    return {
        "checked": len(results),
        "results": results,
    }


@flow(
    name="historical-backfill-flow",
    description="Coleta de períodos históricos explicitamente selecionados",
    task_runner=SequentialTaskRunner(),
    log_prints=True,
)
async def historical_backfill_flow(
    source: str,
    indicator: str,
    municipalities: list[str],
    start_period: str,
    end_period: str,
    batch_size: int = 5,
):
    logger = get_run_logger()
    prefect_run_id = str(datetime.utcnow().timestamp())

    logger.info(f"Starting historical-backfill-flow: {source}/{indicator} for {municipalities} from {start_period} to {end_period}")

    pipeline_map = {
        "ibge": "ibge-demography",
        "ibge_economy": "ibge-economy",
        "ibge_geospatial": "ibge-geospatial",
        "cadastur": "cadastur-ingestion",
    }

    pipeline_code = pipeline_map.get(source, "ibge-demography")

    start_year = int(start_period)
    end_year = int(end_period)
    periods = [str(y) for y in range(start_year, end_year + 1)]

    results = {"completed": [], "failed": [], "pending": periods.copy()}

    for i in range(0, len(periods), batch_size):
        batch = periods[i:i + batch_size]
        for period in batch:
            try:
                bronze_context = await bronze_pipeline.execute(
                    pipeline_code=pipeline_code,
                    territory_codes=municipalities,
                    reference_period=period,
                    prefect_run_id=prefect_run_id,
                )

                if bronze_context.run.status in (PipelineStatus.SUCCESS, PipelineStatus.PARTIAL_SUCCESS):
                    await silver_pipeline.execute(
                        pipeline_code=pipeline_code,
                        territory_codes=municipalities,
                        reference_period=period,
                        prefect_run_id=prefect_run_id,
                    )
                    results["completed"].append(period)
                else:
                    results["failed"].append(period)
            except Exception as e:
                logger.error(f"Backfill failed for period {period}: {e}")
                results["failed"].append(period)

            results["pending"].remove(period)

    logger.info(f"Historical backfill completed: {len(results['completed'])} succeeded, {len(results['failed'])} failed")
    return results


@flow(
    name="snapshot-reprocessing-flow",
    description="Reprocessamento de snapshots existentes sem consultar fontes externas",
    task_runner=SequentialTaskRunner(),
    log_prints=True,
)
async def snapshot_reprocessing_flow(
    snapshot_id: int,
    dry_run: bool = False,
    force: bool = False,
):
    logger = get_run_logger()
    prefect_run_id = str(datetime.utcnow().timestamp())

    logger.info(f"Starting snapshot-reprocessing-flow for snapshot {snapshot_id}, dry_run={dry_run}")

    from sqlalchemy import text

    from ..core.database import SessionLocal

    async with SessionLocal() as session:
        result = await session.execute(
            text("SELECT * FROM bronze.raw_payloads WHERE id = :id"),
            {"id": snapshot_id},
        )
        snapshot = result.first()

        if not snapshot:
            raise ValueError(f"Snapshot not found: {snapshot_id}")

        pipeline_code = snapshot.content.get("pipeline") if isinstance(snapshot.content, dict) else None
        snapshot.content.get("dataset") if isinstance(snapshot.content, dict) else None

        if not pipeline_code:
            raise ValueError(f"Snapshot {snapshot_id} missing pipeline information")

        if pipeline_code == "ibge-localities":
            await silver_pipeline.execute(
                pipeline_code="ibge-localities",
                territory_codes=[],
                prefect_run_id=prefect_run_id,
            )
        elif pipeline_code in ("ibge-demography", "ibge-economy", "ibge-geospatial"):
            await silver_pipeline.execute(
                pipeline_code=pipeline_code,
                territory_codes=[],
                prefect_run_id=prefect_run_id,
            )
        elif pipeline_code == "cadastur-ingestion":
            await silver_pipeline.execute(
                pipeline_code="cadastur-ingestion",
                territory_codes=[],
                prefect_run_id=prefect_run_id,
            )

        if not dry_run:
            await gold_pipeline.execute(
                pipeline_code="gold-consolidation",
                territory_codes=[],
                prefect_run_id=prefect_run_id,
            )

    logger.info("Snapshot reprocessing completed")
    return {"snapshot_id": snapshot_id, "dry_run": dry_run, "status": "completed"}