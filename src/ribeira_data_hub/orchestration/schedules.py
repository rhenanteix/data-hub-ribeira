from prefect.schedules import CronSchedule

PIPELINE_SCHEDULES = {
    "ibge-localities": CronSchedule(
        cron="0 1 * * 0",
        timezone="America/Sao_Paulo",
    ),
    "ibge-demography": CronSchedule(
        cron="0 2 * * 1",
        timezone="America/Sao_Paulo",
    ),
    "ibge-economy": CronSchedule(
        cron="0 2 * * 2",
        timezone="America/Sao_Paulo",
    ),
    "ibge-geospatial": CronSchedule(
        cron="0 3 * * 0",
        timezone="America/Sao_Paulo",
    ),
    "cadastur-ingestion": CronSchedule(
        cron="0 2 * * 3",
        timezone="America/Sao_Paulo",
    ),
    "gold-consolidation": CronSchedule(
        cron="0 4 * * *",
        timezone="America/Sao_Paulo",
    ),
    "freshness-check": CronSchedule(
        cron="0 5 * * *",
        timezone="America/Sao_Paulo",
    ),
    "historical-backfill": None,
    "snapshot-reprocessing": None,
}


def get_schedule(pipeline_code: str):
    return PIPELINE_SCHEDULES.get(pipeline_code)


def is_scheduled(pipeline_code: str) -> bool:
    return PIPELINE_SCHEDULES.get(pipeline_code) is not None