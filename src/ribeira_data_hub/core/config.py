from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_name: str = "Ribeira Data Hub"
    app_env: str = "development"
    app_version: str = "0.5.0"
    database_url: str = "postgresql+psycopg://rdh:rdh@localhost:5432/rdh"
    postgres_db: str = "rdh"
    postgres_user: str = "rdh"
    postgres_password: str = "rdh"
    ibge_localidades_base_url: str = "https://servicodados.ibge.gov.br/api/v1/localidades"
    ibge_agregados_base_url: str = "https://servicodados.ibge.gov.br/api/v3/agregados"
    http_connect_timeout: float = 5.0
    http_read_timeout: float = 30.0
    http_max_retries: int = 3
    log_level: str = "INFO"
    api_page_size: int = 50
    api_max_page_size: int = 200

    # Phase 03: Prefect
    prefect_api_url: str = "http://localhost:4200/api"
    prefect_work_pool_name: str = "default"
    pipeline_timezone: str = "America/Sao_Paulo"
    pipeline_max_concurrency: int = 1
    pipeline_default_timeout: int = 3600
    pipeline_max_retries: int = 2
    pipeline_max_backfill_periods: int = 10

    # Phase 03: Object Storage
    storage_backend: str = "s3"
    s3_endpoint_url: str = "http://localhost:9000"
    s3_region: str = "us-east-1"
    s3_bucket: str = "ribeira-bronze"
    s3_access_key_id: str = "minioadmin"
    s3_secret_access_key: str = "minioadmin"
    s3_use_ssl: bool = False
    storage_local_path: str = "/tmp/ribeira-storage"

    # Phase 03: Gold
    gold_auto_publish: bool = True

    # Phase 05: Security - JWT
    jwt_algorithm: str = "RS256"
    jwt_private_key: str = ""
    jwt_public_key: str = ""
    jwt_audience: str = "ribeira-data-hub"
    jwt_issuer: str = "ribeira-connect"
    access_token_expire_minutes: int = 30
    refresh_token_expire_days: int = 7

    # Phase 05: Security - CORS
    cors_origins: list[str] = ["*"]

    # Phase 05: Security - Rate Limiting
    default_rate_limit_rpm: int = 60
    default_rate_limit_rph: int = 1000


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()