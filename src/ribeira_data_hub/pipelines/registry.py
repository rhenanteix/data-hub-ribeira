import json
from datetime import datetime
from pathlib import Path

from sqlalchemy import text

from ..core.database import SessionLocal
from .exceptions import PipelineDisabledError, PipelineNotFoundError, PipelineValidationError
from .models import PipelineDefinition
from .schemas import PipelineConfig, PipelineRetryPolicy


class PipelineRegistry:
    def __init__(self, config_path: str | None = None):
        self._pipelines: dict[str, PipelineConfig] = {}
        self._config_path = config_path
        self._load_builtin_pipelines()
        if config_path:
            self._load_from_file(config_path)

    def _load_builtin_pipelines(self):
        builtin = [
            PipelineConfig(
                pipeline_code="ibge-localities",
                name="IBGE Localidades",
                description="Atualização de municípios e hierarquias territoriais do IBGE",
                source="IBGE",
                datasets=["municipalities"],
                version="1.0.0",
                enabled=True,
                schedule="0 1 * * 0",
                timezone="America/Sao_Paulo",
                timeout_seconds=1800,
                retry_policy=PipelineRetryPolicy(max_retries=2),
                concurrency_limit=1,
                territory_scope=["3542602", "3514809"],
                dependencies=[],
            ),
            PipelineConfig(
                pipeline_code="ibge-demography",
                name="IBGE Demografia - Estimativas Populacionais",
                description="Atualização de estimativas populacionais anuais do IBGE (agregado 6579)",
                source="IBGE",
                datasets=[
                    "population_estimate",
                ],
                version="1.0.0",
                enabled=True,
                schedule="0 2 * * 1",
                timezone="America/Sao_Paulo",
                timeout_seconds=3600,
                retry_policy=PipelineRetryPolicy(max_retries=2),
                concurrency_limit=1,
                territory_scope=["3542602", "3514809"],
                dependencies=["ibge-localities"],
            ),
            PipelineConfig(
                pipeline_code="ibge-census",
                name="IBGE Censo Demográfico",
                description="Dados do Censo Demográfico 2022: população, área territorial, densidade (agregado 4714)",
                source="IBGE",
                datasets=[
                    "census_population",
                    "census_territorial_area",
                    "population_density",
                ],
                version="1.0.0",
                enabled=True,
                schedule="0 2 * * 2",
                timezone="America/Sao_Paulo",
                timeout_seconds=3600,
                retry_policy=PipelineRetryPolicy(max_retries=2),
                concurrency_limit=1,
                territory_scope=["3542602", "3514809"],
                dependencies=["ibge-localities"],
            ),
            PipelineConfig(
                pipeline_code="ibge-economy",
                name="IBGE Economia - PIB Municipal",
                description="Atualização de indicadores econômicos: PIB municipal, PIB per capita, VAs setoriais (agregado 5938)",
                source="IBGE",
                datasets=[
                    "municipality_gdp",
                    "municipality_gdp_per_capita",
                    "agriculture_gva",
                    "industry_gva",
                    "services_gva",
                    "public_administration_gva",
                ],
                version="1.0.0",
                enabled=True,
                schedule="0 2 * * 3",
                timezone="America/Sao_Paulo",
                timeout_seconds=3600,
                retry_policy=PipelineRetryPolicy(max_retries=2),
                concurrency_limit=1,
                territory_scope=["3542602", "3514809"],
                dependencies=["ibge-localities"],
            ),
            PipelineConfig(
                pipeline_code="cadastur-ingestion",
                name="Cadastur Ingestion",
                description="Descoberta e atualização de recursos turísticos oficiais do Cadastur",
                source="MTUR",
                datasets=[
                    "registered_accommodation_providers",
                    "registered_food_service_providers",
                    "registered_travel_agencies",
                    "registered_tourism_providers",
                ],
                version="1.0.0",
                enabled=True,
                schedule="0 2 * * 3",
                timezone="America/Sao_Paulo",
                timeout_seconds=3600,
                retry_policy=PipelineRetryPolicy(max_retries=2),
                concurrency_limit=1,
                territory_scope=["3542602", "3514809"],
                dependencies=["ibge-localities"],
            ),
            PipelineConfig(
                pipeline_code="ibge-geospatial",
                name="IBGE Geoespacial",
                description="Coleta e processamento de geometrias municipais e divisões regionais do IBGE",
                source="IBGE",
                datasets=[
                    "municipality_geometries",
                    "immediate_regions",
                    "intermediate_regions",
                    "microregions",
                    "mesoregions",
                ],
                version="1.0.0",
                enabled=True,
                schedule="0 3 * * 0",
                timezone="America/Sao_Paulo",
                timeout_seconds=3600,
                retry_policy=PipelineRetryPolicy(max_retries=2),
                concurrency_limit=1,
                territory_scope=["3542602", "3514809"],
                dependencies=["ibge-localities"],
            ),
            PipelineConfig(
                pipeline_code="gold-consolidation",
                name="Gold Consolidation",
                description="Publicação de indicadores consolidados após ingestões bem-sucedidas",
                source="INTERNAL",
                datasets=["all"],
                version="1.0.0",
                enabled=True,
                schedule="0 4 * * *",
                timezone="America/Sao_Paulo",
                timeout_seconds=1800,
                retry_policy=PipelineRetryPolicy(max_retries=1),
                concurrency_limit=1,
                territory_scope=["3542602", "3514809"],
                dependencies=["ibge-demography", "ibge-census", "ibge-economy", "cadastur-ingestion", "ibge-geospatial"],
            ),
            PipelineConfig(
                pipeline_code="freshness-check",
                name="Data Freshness Check",
                description="Identificação de dados desatualizados, fontes sem atualizações e indicadores sem cobertura",
                source="INTERNAL",
                datasets=["all"],
                version="1.0.0",
                enabled=True,
                schedule="0 5 * * *",
                timezone="America/Sao_Paulo",
                timeout_seconds=900,
                retry_policy=PipelineRetryPolicy(max_retries=1),
                concurrency_limit=1,
                territory_scope=[],
                dependencies=[],
            ),
            PipelineConfig(
                pipeline_code="historical-backfill",
                name="Historical Backfill",
                description="Coleta de períodos históricos explicitamente selecionados",
                source="MULTIPLE",
                datasets=["all"],
                version="1.0.0",
                enabled=True,
                schedule=None,
                timezone="America/Sao_Paulo",
                timeout_seconds=7200,
                retry_policy=PipelineRetryPolicy(max_retries=1),
                concurrency_limit=1,
                territory_scope=["3542602", "3514809"],
                dependencies=[],
            ),
            PipelineConfig(
                pipeline_code="snapshot-reprocessing",
                name="Snapshot Reprocessing",
                description="Reprocessamento de snapshots Bronze existentes sem consultar fontes externas",
                source="INTERNAL",
                datasets=["all"],
                version="1.0.0",
                enabled=True,
                schedule=None,
                timezone="America/Sao_Paulo",
                timeout_seconds=3600,
                retry_policy=PipelineRetryPolicy(max_retries=1),
                concurrency_limit=1,
                territory_scope=[],
                dependencies=[],
            ),
        ]
        for pipeline in builtin:
            self._pipelines[pipeline.pipeline_code] = pipeline

    def _load_from_file(self, config_path: str):
        path = Path(config_path)
        if path.exists():
            with open(path) as f:
                data = json.load(f)
            for item in data.get("pipelines", []):
                retry_policy = PipelineRetryPolicy(**item.get("retry_policy", {}))
                config = PipelineConfig(**item, retry_policy=retry_policy)
                self._pipelines[config.pipeline_code] = config

    def get(self, pipeline_code: str) -> PipelineConfig:
        if pipeline_code not in self._pipelines:
            raise PipelineNotFoundError(f"Pipeline not found: {pipeline_code}")
        return self._pipelines[pipeline_code]

    def get_enabled(self, pipeline_code: str) -> PipelineConfig:
        pipeline = self.get(pipeline_code)
        if not pipeline.enabled:
            raise PipelineDisabledError(f"Pipeline is disabled: {pipeline_code}")
        return pipeline

    def list_all(self) -> list[PipelineConfig]:
        return list(self._pipelines.values())

    def list_enabled(self) -> list[PipelineConfig]:
        return [p for p in self._pipelines.values() if p.enabled]

    def list_scheduled(self) -> list[PipelineConfig]:
        return [p for p in self._pipelines.values() if p.enabled and p.schedule]

    def validate_territory_scope(self, pipeline_code: str, territory_codes: list[str]) -> list[str]:
        pipeline = self.get(pipeline_code)
        if not pipeline.territory_scope:
            return territory_codes
        if not territory_codes:
            return pipeline.territory_scope
        invalid = set(territory_codes) - set(pipeline.territory_scope)
        if invalid and not all(c in pipeline.territory_scope for c in territory_codes):
            raise PipelineValidationError(
                f"Territory codes not in pipeline scope: {invalid}. "
                f"Allowed: {pipeline.territory_scope}"
            )
        return territory_codes

    def register(self, config: PipelineConfig):
        self._pipelines[config.pipeline_code] = config

    def unregister(self, pipeline_code: str):
        if pipeline_code in self._pipelines:
            del self._pipelines[pipeline_code]

    def save_to_file(self, config_path: str):
        data = {
            "pipelines": [
                {
                    "pipeline_code": p.pipeline_code,
                    "name": p.name,
                    "description": p.description,
                    "source": p.source,
                    "datasets": p.datasets,
                    "version": p.version,
                    "enabled": p.enabled,
                    "schedule": p.schedule,
                    "timezone": p.timezone,
                    "timeout_seconds": p.timeout_seconds,
                    "retry_policy": p.retry_policy.model_dump(),
                    "concurrency_limit": p.concurrency_limit,
                    "territory_scope": p.territory_scope,
                    "dependencies": p.dependencies,
                    "metadata": p.metadata,
                }
                for p in self._pipelines.values()
            ]
        }
        with open(config_path, "w") as f:
            json.dump(data, f, indent=2)

    async def sync_to_database(self):
        """Sync pipeline definitions to the database."""
        import json
        async with SessionLocal() as session:
            # Create lock table if not exists
            await session.execute(
                text("""
                    CREATE TABLE IF NOT EXISTS ops.pipeline_locks (
                        lock_key VARCHAR(200) PRIMARY KEY,
                        acquired_at TIMESTAMPTZ DEFAULT now()
                    )
                """)
            )
            await session.commit()
            
            for config in self._pipelines.values():
                if not config.enabled:
                    continue
                existing = await session.execute(
                    text("SELECT id FROM ops.pipeline_definitions WHERE pipeline_code = :code"),
                    {"code": config.pipeline_code},
                )
                if existing.first():
                    await session.execute(
                        text("""
                            UPDATE ops.pipeline_definitions
                            SET name = :name, description = :description, source = :source,
                                datasets = :datasets, version = :version, enabled = :enabled,
                                schedule = :schedule, timezone = :timezone,
                                timeout_seconds = :timeout_seconds, retry_policy = :retry_policy,
                                concurrency_limit = :concurrency_limit, territory_scope = :territory_scope,
                                dependencies = :dependencies, metadata = :metadata,
                                updated_at = :updated_at
                            WHERE pipeline_code = :code
                        """),
                        {
                            "code": config.pipeline_code,
                            "name": config.name,
                            "description": config.description,
                            "source": config.source,
                            "datasets": json.dumps(config.datasets),
                            "version": config.version,
                            "enabled": config.enabled,
                            "schedule": config.schedule,
                            "timezone": config.timezone,
                            "timeout_seconds": config.timeout_seconds,
                            "retry_policy": json.dumps(config.retry_policy.model_dump()),
                            "concurrency_limit": config.concurrency_limit,
                            "territory_scope": json.dumps(config.territory_scope),
                            "dependencies": json.dumps(config.dependencies),
                            "metadata": json.dumps(config.metadata),
                            "updated_at": datetime.utcnow(),
                        },
                    )
                else:
                    session.add(
                        PipelineDefinition(
                            pipeline_code=config.pipeline_code,
                            name=config.name,
                            description=config.description,
                            source=config.source,
                            datasets=config.datasets,
                            version=config.version,
                            enabled=config.enabled,
                            schedule=config.schedule,
                            timezone=config.timezone,
                            timeout_seconds=config.timeout_seconds,
                            retry_policy=config.retry_policy.model_dump(),
                            concurrency_limit=config.concurrency_limit,
                            territory_scope=config.territory_scope,
                            dependencies=config.dependencies,
                            pipeline_metadata=config.metadata,
                        )
                    )
            await session.commit()


_registry: PipelineRegistry | None = None


def get_pipeline_registry(config_path: str | None = None) -> PipelineRegistry:
    global _registry
    if _registry is None:
        _registry = PipelineRegistry(config_path)
    return _registry