from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_name: str = "Ribeira Data Hub"
    app_env: str = "development"
    app_version: str = "0.2.0"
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


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
