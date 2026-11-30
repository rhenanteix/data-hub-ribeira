from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class OrchestrationSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    prefect_api_url: str = "http://localhost:4200/api"
    prefect_work_pool_name: str = "default"
    pipeline_timezone: str = "America/Sao_Paulo"
    pipeline_max_concurrency: int = 1
    pipeline_default_timeout: int = 3600
    pipeline_max_retries: int = 2
    pipeline_max_backfill_periods: int = 10

    enable_scheduled_flows: bool = True
    enable_manual_flows: bool = True
    log_level: str = "INFO"


@lru_cache
def get_orchestration_settings() -> OrchestrationSettings:
    return OrchestrationSettings()