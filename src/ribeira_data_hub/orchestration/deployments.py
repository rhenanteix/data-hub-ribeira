from prefect.deployments import Deployment

from .flows import (
    cadastur_ingestion_flow,
    freshness_check_flow,
    gold_consolidation_flow,
    historical_backfill_flow,
    ibge_demography_flow,
    ibge_economy_flow,
    ibge_geospatial_flow,
    ibge_localities_flow,
    snapshot_reprocessing_flow,
)
from .schedules import PIPELINE_SCHEDULES


def build_deployments() -> list[Deployment]:
    deployments = [
        Deployment.build_from_flow(
            flow=ibge_localities_flow,
            name="ibge-localities-scheduled",
            schedule=PIPELINE_SCHEDULES.get("ibge-localities"),
            parameters={"territory_codes": ["3542602", "3514809"]},
            work_pool_name="default",
            tags=["ibge", "localities", "scheduled"],
        ),
        Deployment.build_from_flow(
            flow=ibge_demography_flow,
            name="ibge-demography-scheduled",
            schedule=PIPELINE_SCHEDULES.get("ibge-demography"),
            parameters={"territory_codes": ["3542602", "3514809"]},
            work_pool_name="default",
            tags=["ibge", "demography", "scheduled"],
        ),
        Deployment.build_from_flow(
            flow=ibge_economy_flow,
            name="ibge-economy-scheduled",
            schedule=PIPELINE_SCHEDULES.get("ibge-economy"),
            parameters={"territory_codes": ["3542602", "3514809"]},
            work_pool_name="default",
            tags=["ibge", "economy", "scheduled"],
        ),
        Deployment.build_from_flow(
            flow=cadastur_ingestion_flow,
            name="cadastur-ingestion-scheduled",
            schedule=PIPELINE_SCHEDULES.get("cadastur-ingestion"),
            parameters={"territory_codes": ["3542602", "3514809"]},
            work_pool_name="default",
            tags=["cadastur", "tourism", "scheduled"],
        ),
        Deployment.build_from_flow(
            flow=ibge_geospatial_flow,
            name="ibge-geospatial-scheduled",
            schedule=PIPELINE_SCHEDULES.get("ibge-geospatial"),
            parameters={"territory_codes": ["3542602", "3514809"]},
            work_pool_name="default",
            tags=["ibge", "geospatial", "scheduled"],
        ),
        Deployment.build_from_flow(
            flow=gold_consolidation_flow,
            name="gold-consolidation-scheduled",
            schedule=PIPELINE_SCHEDULES.get("gold-consolidation"),
            parameters={"territory_codes": ["3542602", "3514809"]},
            work_pool_name="default",
            tags=["gold", "consolidation", "scheduled"],
        ),
        Deployment.build_from_flow(
            flow=freshness_check_flow,
            name="freshness-check-scheduled",
            schedule=PIPELINE_SCHEDULES.get("freshness-check"),
            parameters={"territory_codes": ["3542602", "3514809"]},
            work_pool_name="default",
            tags=["monitoring", "freshness", "scheduled"],
        ),
        Deployment.build_from_flow(
            flow=historical_backfill_flow,
            name="historical-backfill-on-demand",
            schedule=None,
            work_pool_name="default",
            tags=["backfill", "historical", "on-demand"],
        ),
        Deployment.build_from_flow(
            flow=snapshot_reprocessing_flow,
            name="snapshot-reprocessing-on-demand",
            schedule=None,
            work_pool_name="default",
            tags=["reprocessing", "snapshot", "on-demand"],
        ),
    ]
    return deployments


async def register_all_deployments():
    deployments = build_deployments()
    for deployment in deployments:
        deployment.apply()


def get_deployment_names() -> list[str]:
    return [d.name for d in build_deployments()]