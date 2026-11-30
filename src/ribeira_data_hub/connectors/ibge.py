from urllib.parse import quote

import httpx

from ..core.config import settings
from .http_client import build_client, get_json, get_content
from .period_resolver import PeriodPolicy, period_resolver, sidra_resolver
from .registry.base import Connector, ConnectorConfig
from .registry.registry import register


class IBGEConnector:
    def __init__(self):
        self.loc = settings.ibge_localidades_base_url
        self.agg = settings.ibge_agregados_base_url
        self.sidra = "https://apisidra.ibge.gov.br/values"

    async def municipalities_by_state(self, uf_code: int):
        url = f"{self.loc}/estados/{uf_code}/municipios"
        async with build_client() as c:
            data, r = await get_json(c, url)
        return data, url, {}

    async def municipality(self, code: str):
        url = f"{self.loc}/municipios/{code}"
        async with build_client() as c:
            data, r = await get_json(c, url)
        return data, url, {}

    async def aggregates_metadata(self, external_id: str = "6579"):
        url = f"{self.agg}/{external_id}/metadados"
        async with build_client() as c:
            data, r = await get_json(c, url)
        return data, url, {}

    async def aggregates_periods(self, external_id: str = "6579"):
        url = f"{self.agg}/{external_id}/periodos"
        async with build_client() as c:
            data, r = await get_json(c, url)
        return data, url, {}

    async def aggregates_values(
        self,
        external_id: str,
        variable_code: str,
        period: str,
        localities: list[str],
    ) -> tuple:
        url = f"{self.agg}/{external_id}/periodos/{period}/variaveis/{variable_code}"
        params = {"localidades": f"N6[{','.join(localities)}]"}
        encoded_params = {k: quote(v, safe='[],') for k, v in params.items()}

        async with build_client() as c:
            data, r = await get_json(c, url, params=encoded_params)
        return data, url, params

    async def fetch_with_fallback(
        self,
        external_id: str,
        variable_code: str,
        period: str,
        localities: list[str],
        policy: PeriodPolicy = PeriodPolicy.LATEST,
    ) -> tuple:
        resolved = await period_resolver.resolve_period(
            external_id=external_id,
            variable_code=variable_code,
            policy=policy,
            requested_period=period,
            territory_codes=localities,
        )

        if not resolved.available:
            return None, resolved.period, {"error": resolved.metadata.get("error", "Period not available")}

        effective_period = resolved.period
        data, url, params = await self.aggregates_values(
            external_id=external_id,
            variable_code=variable_code,
            period=effective_period,
            localities=localities,
        )

        if data is None or (isinstance(data, list) and len(data) == 0):
            sidra_data = await sidra_resolver.get_data(
                table_code=external_id,
                territory_level="6",
                territory_codes=localities,
                variable_code=variable_code,
                period=effective_period,
            )
            if sidra_data:
                return sidra_data, url, {**params, "source": "sidra", "fallback": True}

        return data, url, {**params, "resolved_period": effective_period, "policy": policy.value, "resolution": resolved.metadata}


class IBGELocalidadesConnector(Connector):
    config = ConnectorConfig(
        connector_id="ibge_localidades",
        name="IBGE Localidades",
        source="IBGE",
        kind="api",
        base_url=settings.ibge_localidades_base_url,
        supported_datasets=["municipalities", "states", "regions"],
        rate_limit_rpm=60,
        timeout_seconds=30,
        license="CC-BY 4.0",
        metadata={"description": "IBGE Localidades API - municipalities, states, regions"}
    )

    def __init__(self):
        self._c = None

    async def health(self) -> bool:
        try:
            async with httpx.AsyncClient(timeout=10) as c:
                r = await c.get(f"{settings.ibge_localidades_base_url}/estados/35/municipios")
                return r.status_code == 200
        except Exception:
            return False

    async def discover_metadata(self) -> dict:
        c = IBGEConnector()
        data, url, _ = await c.municipalities_by_state(35)
        return {"count": len(data), "url": url}

    async def collect(self, **kwargs) -> list[dict]:
        c = IBGEConnector()
        state = kwargs.get("state", 35)
        data, url, _ = await c.municipalities_by_state(state)
        return data

    async def discover_datasets(self) -> list[dict]:
        return [
            {"external_id": "municipalities", "name": "Municipalities", "description": "Brazilian municipalities"},
            {"external_id": "states", "name": "States", "description": "Brazilian states"},
            {"external_id": "immediate_regions", "name": "Immediate Regions", "description": "Regiões Imediatas"},
            {"external_id": "intermediate_regions", "name": "Intermediate Regions", "description": "Regiões Intermediárias"},
            {"external_id": "micro_regions", "name": "Micro Regions", "description": "Microrregiões"},
            {"external_id": "meso_regions", "name": "Meso Regions", "description": "Mesorregiões"},
        ]

    async def discover_resources(self, dataset_external_id: str) -> list[dict]:
        c = IBGEConnector()
        if dataset_external_id == "municipalities":
            data, url, _ = await c.municipalities_by_state(35)
            return [{"resource_id": "municipalities_35", "name": "SP Municipalities", "format": "json", "download_url": url, "metadata": {}}]
        return []

    async def download_resource(self, resource: dict, target_path: str) -> dict:
        url = resource.get("download_url")
        if not url:
            return {"success": False, "error": "No download URL"}
        try:
            async with build_client() as c:
                content, _ = await get_content(c, url)
            with open(target_path, "wb") as f:
                f.write(content)
            return {"success": True, "file_path": target_path, "size_bytes": len(content)}
        except Exception as e:
            return {"success": False, "error": str(e)}

    async def parse_resource(self, file_path: str, resource: dict) -> list[dict]:
        import json
        with open(file_path, "r", encoding="utf-8") as f:
            return json.load(f)

    async def transform_data(self, data: list[dict], dataset: dict) -> list[dict]:
        return data

    async def validate_data(self, data: list[dict], dataset: dict) -> tuple[bool, list[dict]]:
        return True, []

    async def publish_data(self, data: list[dict], dataset: dict) -> dict:
        return {"published": len(data), "target": "catalog.datasets"}


VARIABLE_MAPPING = {
    "6579": {
        "population_estimate": "9324",
    },
    "4714": {
        "census_population": "93",
        "census_territorial_area": "6318",
        "population_density": "614",
    },
    "5938": {
        "municipality_gdp": "37",
        "municipality_gdp_per_capita": "548",
        "agriculture_gva": "513",
        "industry_gva": "517",
        "services_gva": "6575",
        "public_administration_gva": "525",
    },
}


class IBGEAgregadosConnector(Connector):
    config = ConnectorConfig(
        connector_id="ibge_agregados",
        name="IBGE Agregados",
        source="IBGE",
        kind="api",
        base_url=settings.ibge_agregados_base_url,
        supported_datasets=["population_estimate", "census_population", "census_territorial_area", "population_density", "municipality_gdp", "municipality_gdp_per_capita", "agriculture_gva", "industry_gva", "services_gva", "public_administration_gva"],
        rate_limit_rpm=60,
        timeout_seconds=60,
        license="CC-BY 4.0",
        metadata={"description": "IBGE Agregados API - statistical tables"}
    )

    async def health(self) -> bool:
        try:
            async with httpx.AsyncClient(timeout=10) as c:
                r = await c.get(f"{settings.ibge_agregados_base_url}/6579/metadados")
                return r.status_code == 200
        except Exception:
            return False

    async def discover_metadata(self) -> dict:
        c = IBGEConnector()
        data, url, _ = await c.aggregates_metadata()
        return {"url": url}

    async def collect(self, **kwargs) -> list[dict]:
        c = IBGEConnector()
        dataset_code = kwargs.get("dataset_code", "population_estimate")
        period = kwargs.get("period", "latest")
        codes = kwargs.get("municipalities", [])

        external_id = self._get_external_id(dataset_code)
        variable_code = self._get_variable_code(dataset_code)

        if not external_id or not variable_code:
            return [{"error": f"Unknown dataset: {dataset_code}"}]

        policy = PeriodPolicy.LATEST if period == "latest" else PeriodPolicy.EXACT

        data, url, params = await c.fetch_with_fallback(
            external_id=external_id,
            variable_code=variable_code,
            period=period if period != "latest" else "",
            localities=codes,
            policy=policy,
        )

        return data if data else []

    async def discover_datasets(self) -> list[dict]:
        datasets = []
        for ext_id, mapping in VARIABLE_MAPPING.items():
            for name in mapping.keys():
                datasets.append({"external_id": f"{ext_id}_{name}", "name": name, "description": f"IBGE Table {ext_id} - {name}"})
        return datasets

    async def discover_resources(self, dataset_external_id: str) -> list[dict]:
        return [{"resource_id": dataset_external_id, "name": dataset_external_id, "format": "json", "download_url": "", "metadata": {}}]

    async def download_resource(self, resource: dict, target_path: str) -> dict:
        return {"success": True, "file_path": target_path, "size_bytes": 0}

    async def parse_resource(self, file_path: str, resource: dict) -> list[dict]:
        return []

    async def transform_data(self, data: list[dict], dataset: dict) -> list[dict]:
        return data

    async def validate_data(self, data: list[dict], dataset: dict) -> tuple[bool, list[dict]]:
        return True, []

    async def publish_data(self, data: list[dict], dataset: dict) -> dict:
        return {"published": len(data), "target": "silver.ibge_indicators"}

    def _get_external_id(self, dataset_code: str) -> str | None:
        for ext_id, mapping in VARIABLE_MAPPING.items():
            if dataset_code in mapping:
                return ext_id
        return None

    def _get_variable_code(self, dataset_code: str) -> str | None:
        for _ext_id, mapping in VARIABLE_MAPPING.items():
            if dataset_code in mapping:
                return mapping[dataset_code]
        return None


class IBGEDemographyConnector(Connector):
    config = ConnectorConfig(
        connector_id="ibge_demography",
        name="IBGE Demografia",
        source="IBGE",
        kind="api",
        base_url=settings.ibge_agregados_base_url,
        supported_datasets=["population_estimate"],
        rate_limit_rpm=60,
        timeout_seconds=60,
        license="CC-BY 4.0",
        metadata={"description": "IBGE Demography - population estimates"}
    )

    async def health(self) -> bool:
        return True

    async def discover_metadata(self) -> dict:
        c = IBGEConnector()
        data, url, _ = await c.aggregates_metadata("6579")
        return {"url": url}

    async def collect(self, **kwargs) -> list[dict]:
        c = IBGEConnector()
        period = kwargs.get("period", "latest")
        codes = kwargs.get("municipalities", [])

        policy = PeriodPolicy.LATEST if period == "latest" else PeriodPolicy.EXACT

        data, url, params = await c.fetch_with_fallback(
            external_id="6579",
            variable_code="9324",
            period=period if period != "latest" else "",
            localities=codes,
            policy=policy,
        )
        return data if data else []

    async def discover_datasets(self) -> list[dict]:
        return [{"external_id": "population_estimate", "name": "Population Estimate", "description": "IBGE Population Estimates"}]

    async def discover_resources(self, dataset_external_id: str) -> list[dict]:
        return [{"resource_id": dataset_external_id, "name": dataset_external_id, "format": "json", "download_url": "", "metadata": {}}]

    async def download_resource(self, resource: dict, target_path: str) -> dict:
        return {"success": True, "file_path": target_path, "size_bytes": 0}

    async def parse_resource(self, file_path: str, resource: dict) -> list[dict]:
        return []

    async def transform_data(self, data: list[dict], dataset: dict) -> list[dict]:
        return data

    async def validate_data(self, data: list[dict], dataset: dict) -> tuple[bool, list[dict]]:
        return True, []

    async def publish_data(self, data: list[dict], dataset: dict) -> dict:
        return {"published": len(data), "target": "silver.ibge_indicators"}


class IBGECensusConnector(Connector):
    config = ConnectorConfig(
        connector_id="ibge_census",
        name="IBGE Censo",
        source="IBGE",
        kind="api",
        base_url=settings.ibge_agregados_base_url,
        supported_datasets=["census_population", "census_territorial_area", "population_density"],
        rate_limit_rpm=60,
        timeout_seconds=60,
        license="CC-BY 4.0",
        metadata={"description": "IBGE Census 2022 data"}
    )

    async def health(self) -> bool:
        return True

    async def discover_metadata(self) -> dict:
        c = IBGEConnector()
        data, url, _ = await c.aggregates_metadata("4714")
        return {"url": url}

    async def collect(self, **kwargs) -> list[dict]:
        c = IBGEConnector()
        dataset_code = kwargs.get("dataset_code", "census_population")
        period = kwargs.get("period", "2022")
        codes = kwargs.get("municipalities", [])

        variable_code = VARIABLE_MAPPING.get("4714", {}).get(dataset_code)
        if not variable_code:
            return [{"error": f"Unknown census dataset: {dataset_code}"}]

        policy = PeriodPolicy.EXACT

        data, url, params = await c.fetch_with_fallback(
            external_id="4714",
            variable_code=variable_code,
            period=period,
            localities=codes,
            policy=policy,
        )
        return data if data else []

    async def discover_datasets(self) -> list[dict]:
        return [
            {"external_id": "census_population", "name": "Census Population", "description": "2022 Census Population"},
            {"external_id": "census_territorial_area", "name": "Territorial Area", "description": "2022 Census Territorial Area"},
            {"external_id": "population_density", "name": "Population Density", "description": "2022 Census Population Density"},
        ]

    async def discover_resources(self, dataset_external_id: str) -> list[dict]:
        return [{"resource_id": dataset_external_id, "name": dataset_external_id, "format": "json", "download_url": "", "metadata": {}}]

    async def download_resource(self, resource: dict, target_path: str) -> dict:
        return {"success": True, "file_path": target_path, "size_bytes": 0}

    async def parse_resource(self, file_path: str, resource: dict) -> list[dict]:
        return []

    async def transform_data(self, data: list[dict], dataset: dict) -> list[dict]:
        return data

    async def validate_data(self, data: list[dict], dataset: dict) -> tuple[bool, list[dict]]:
        return True, []

    async def publish_data(self, data: list[dict], dataset: dict) -> dict:
        return {"published": len(data), "target": "silver.ibge_indicators"}


class IBGEEconomyConnector(Connector):
    config = ConnectorConfig(
        connector_id="ibge_economy",
        name="IBGE Economia",
        source="IBGE",
        kind="api",
        base_url=settings.ibge_agregados_base_url,
        supported_datasets=["municipality_gdp", "municipality_gdp_per_capita", "agriculture_gva", "industry_gva", "services_gva", "public_administration_gva"],
        rate_limit_rpm=60,
        timeout_seconds=60,
        license="CC-BY 4.0",
        metadata={"description": "IBGE Municipal GDP and GVA data"}
    )

    async def health(self) -> bool:
        return True

    async def discover_metadata(self) -> dict:
        c = IBGEConnector()
        data, url, _ = await c.aggregates_metadata("5938")
        return {"url": url}

    async def collect(self, **kwargs) -> list[dict]:
        c = IBGEConnector()
        dataset_code = kwargs.get("dataset_code", "municipality_gdp")
        period = kwargs.get("period", "latest")
        codes = kwargs.get("municipalities", [])

        variable_code = VARIABLE_MAPPING.get("5938", {}).get(dataset_code)
        if not variable_code:
            return [{"error": f"Unknown economy dataset: {dataset_code}"}]

        policy = PeriodPolicy.LATEST if period == "latest" else PeriodPolicy.EXACT

        data, url, params = await c.fetch_with_fallback(
            external_id="5938",
            variable_code=variable_code,
            period=period if period != "latest" else "",
            localities=codes,
            policy=policy,
        )
        return data if data else []

    async def discover_datasets(self) -> list[dict]:
        return [
            {"external_id": "municipality_gdp", "name": "Municipal GDP", "description": "Municipal GDP"},
            {"external_id": "municipality_gdp_per_capita", "name": "GDP per Capita", "description": "Municipal GDP per Capita"},
            {"external_id": "agriculture_gva", "name": "Agriculture GVA", "description": "Agriculture Gross Value Added"},
            {"external_id": "industry_gva", "name": "Industry GVA", "description": "Industry Gross Value Added"},
            {"external_id": "services_gva", "name": "Services GVA", "description": "Services Gross Value Added"},
            {"external_id": "public_administration_gva", "name": "Public Admin GVA", "description": "Public Administration Gross Value Added"},
        ]

    async def discover_resources(self, dataset_external_id: str) -> list[dict]:
        return [{"resource_id": dataset_external_id, "name": dataset_external_id, "format": "json", "download_url": "", "metadata": {}}]

    async def download_resource(self, resource: dict, target_path: str) -> dict:
        return {"success": True, "file_path": target_path, "size_bytes": 0}

    async def parse_resource(self, file_path: str, resource: dict) -> list[dict]:
        return []

    async def transform_data(self, data: list[dict], dataset: dict) -> list[dict]:
        return data

    async def validate_data(self, data: list[dict], dataset: dict) -> tuple[bool, list[dict]]:
        return True, []

    async def publish_data(self, data: list[dict], dataset: dict) -> dict:
        return {"published": len(data), "target": "silver.ibge_indicators"}


register(IBGELocalidadesConnector())
register(IBGEAgregadosConnector())
register(IBGEDemographyConnector())
register(IBGECensusConnector())
register(IBGEEconomyConnector())


class IBGEGeoConnector(Connector):
    config = ConnectorConfig(
        connector_id="ibge_geospatial",
        name="IBGE Geoespacial",
        source="IBGE",
        kind="api",
        base_url=settings.ibge_localidades_base_url,
        supported_datasets=["municipality_boundaries", "state_boundaries", "immediate_regions", "intermediate_regions", "micro_regions", "meso_regions"],
        discovery_strategy={
            "method": "malhas_api",
            "fallback": "geobr_package"
        },
        download_strategy={
            "method": "geojson_download",
            "fallback_urls": [
                "https://raw.githubusercontent.com/tbrugz/geodata-br/master/geojson/geojs-100-mun.json",
                "https://raw.githubusercontent.com/tbrugz/geodata-br/master/geojson/geojs-35-mun.json",
                "https://github.com/tbrugz/geodata-br/raw/master/geojson/geojs-100-mun.json",
                "https://github.com/tbrugz/geodata-br/raw/master/geojson/geojs-35-mun.json",
                "https://raw.githubusercontent.com/ipeaGIT/geobr/master/data-raw/malhas_municipais/municipio_2022.geojson",
                "https://github.com/ipeaGIT/geobr/raw/master/data-raw/malhas_municipais/municipio_2022.geojson",
                "https://raw.githubusercontent.com/kelvins/geobr/master/data-raw/malhas_municipais/municipio_2022.geojson"
            ]
        },
        parsing_strategy={
            "geojson": {"engine": "geopandas"},
            "zip": {"extract": True, "parse_nested": True}
        },
        transformation_strategy={
            "geometry_field": "geometry",
            "code_field": "CD_MUN",
            "name_field": "NM_MUN",
            "uf_field": "SIGLA_UF",
            "target_crs": "EPSG:4674"
        },
        validation_strategy={
            "required_fields": ["CD_MUN", "geometry"],
            "geometry_type": ["Polygon", "MultiPolygon"],
            "crs": "EPSG:4674"
        },
        publication_strategy={
            "target_schema": "geo",
            "target_table": "municipality_boundaries",
            "upsert_keys": ["code_muni"]
        },
        rate_limit_rpm=10,
        timeout_seconds=120,
        retry_policy={"max_retries": 3, "retry_delay_seconds": 60, "exponential_backoff": True},
        license="CC-BY 4.0",
        metadata={"description": "IBGE Geospatial boundaries with fallback to geobr package"}
    )

    def __init__(self):
        self.loc = settings.ibge_localidades_base_url

    async def health(self) -> bool:
        fallback_urls = [
            "https://raw.githubusercontent.com/tbrugz/geodata-br/master/geojson/geojs-100-mun.json",
            "https://raw.githubusercontent.com/tbrugz/geodata-br/master/geojson/geojs-35-mun.json",
            "https://github.com/tbrugz/geodata-br/raw/master/geojson/geojs-100-mun.json",
            "https://github.com/tbrugz/geodata-br/raw/master/geojson/geojs-35-mun.json"
        ]
        try:
            async with httpx.AsyncClient(timeout=10) as c:
                r = await c.get(f"{self.loc}/malhas/35?formato=geojson")
                if r.status_code == 200:
                    return True
        except Exception:
            pass
        for fb_url in fallback_urls:
            try:
                async with httpx.AsyncClient(timeout=10) as c:
                    r = await c.get(fb_url)
                    if r.status_code == 200:
                        return True
            except Exception:
                continue
        return False

    async def discover_metadata(self) -> dict:
        try:
            async with httpx.AsyncClient(timeout=10) as c:
                r = await c.get(f"{self.loc}/malhas?formato=geojson")
                if r.status_code == 200:
                    data = r.json()
                    return {"url": str(r.url), "layers": data.get("layers", []), "fallback_available": True}
        except Exception:
            pass
        return {"url": "geobr fallback", "layers": ["municipality", "state", "immediate", "intermediate", "micro", "meso"], "fallback_available": True}

    async def collect(self, **kwargs) -> list[dict]:
        state = kwargs.get("state", 35)
        level = kwargs.get("level", "municipality")
        return await self.fetch_geometries(state, level)

    async def discover_datasets(self) -> list[dict]:
        return [
            {"external_id": "municipality_boundaries", "name": "Municipality Boundaries", "description": "Municipal boundaries GeoJSON"},
            {"external_id": "state_boundaries", "name": "State Boundaries", "description": "State boundaries GeoJSON"},
            {"external_id": "immediate_regions", "name": "Immediate Regions", "description": "Regiões Imediatas boundaries"},
            {"external_id": "intermediate_regions", "name": "Intermediate Regions", "description": "Regiões Intermediárias boundaries"},
            {"external_id": "micro_regions", "name": "Micro Regions", "description": "Microrregiões boundaries"},
            {"external_id": "meso_regions", "name": "Meso Regions", "description": "Mesorregiões boundaries"},
        ]

    async def discover_resources(self, dataset_external_id: str) -> list[dict]:
        level_map = {
            "municipality_boundaries": "municipality",
            "state_boundaries": "state",
            "immediate_regions": "immediate",
            "intermediate_regions": "intermediate",
            "micro_regions": "micro",
            "meso_regions": "meso",
        }
        level = level_map.get(dataset_external_id, "municipality")
        
        fallback_urls = {
            "municipality": [
                "https://raw.githubusercontent.com/tbrugz/geodata-br/master/geojson/geojs-100-mun.json",
                "https://raw.githubusercontent.com/tbrugz/geodata-br/master/geojson/geojs-35-mun.json",
                "https://github.com/tbrugz/geodata-br/raw/master/geojson/geojs-100-mun.json",
                "https://github.com/tbrugz/geodata-br/raw/master/geojson/geojs-35-mun.json",
                "https://raw.githubusercontent.com/ipeaGIT/geobr/master/data-raw/malhas_municipais/municipio_2022.geojson",
                "https://github.com/ipeaGIT/geobr/raw/master/data-raw/malhas_municipais/municipio_2022.geojson",
                "https://raw.githubusercontent.com/kelvins/geobr/master/data-raw/malhas_municipais/municipio_2022.geojson"
            ],
            "state": [
                "https://github.com/ipeaGIT/geobr/raw/master/data-raw/malhas_municipais/estado_2022.geojson",
                "https://raw.githubusercontent.com/ipeaGIT/geobr/master/data-raw/malhas_municipais/estado_2022.geojson"
            ],
            "immediate": [
                "https://github.com/ipeaGIT/geobr/raw/master/data-raw/malhas_municipais/regiao_imediata_2022.geojson",
                "https://raw.githubusercontent.com/ipeaGIT/geobr/master/data-raw/malhas_municipais/regiao_imediata_2022.geojson"
            ],
            "intermediate": [
                "https://github.com/ipeaGIT/geobr/raw/master/data-raw/malhas_municipais/regiao_intermediaria_2022.geojson",
                "https://raw.githubusercontent.com/ipeaGIT/geobr/master/data-raw/malhas_municipais/regiao_intermediaria_2022.geojson"
            ],
            "micro": [
                "https://github.com/ipeaGIT/geobr/raw/master/data-raw/malhas_municipais/microrregiao_2022.geojson",
                "https://raw.githubusercontent.com/ipeaGIT/geobr/master/data-raw/malhas_municipais/microrregiao_2022.geojson"
            ],
            "meso": [
                "https://github.com/ipeaGIT/geobr/raw/master/data-raw/malhas_municipais/mesorregiao_2022.geojson",
                "https://raw.githubusercontent.com/ipeaGIT/geobr/master/data-raw/malhas_municipais/mesorregiao_2022.geojson"
            ]
        }
        
        resources = [
            {"resource_id": f"{dataset_external_id}_35", "name": f"SP {level}", "format": "geojson", "download_url": f"{self.loc}/malhas/35?formato=geojson", "metadata": {"level": level}}
        ]
        
        for fb_url in fallback_urls.get(level, []):
            resources.append({"resource_id": f"{dataset_external_id}_fallback_{fb_url.split('/')[-1].split('.')[0]}", "name": f"Fallback {level}", "format": "geojson", "download_url": fb_url, "metadata": {"level": level, "fallback": True}})
        
        return resources

    async def download_resource(self, resource: dict, target_path: str) -> dict:
        url = resource.get("download_url")
        if not url:
            return {"success": False, "error": "No download URL"}

        fallback_urls = self.config.download_strategy.get("fallback_urls", [])
        urls_to_try = [url] + fallback_urls

        for try_url in urls_to_try:
            try:
                async with build_client() as c:
                    content, _ = await get_content(c, try_url)
                with open(target_path, "wb") as f:
                    f.write(content)
                return {"success": True, "file_path": target_path, "size_bytes": len(content), "source_url": try_url}
            except Exception as e:
                continue

        return {"success": False, "error": "All download attempts failed"}

    async def parse_resource(self, file_path: str, resource: dict) -> list[dict]:
        try:
            import geopandas as gpd
            gdf = gpd.read_file(file_path)
            if gdf.crs != "EPSG:4674":
                gdf = gdf.to_crs("EPSG:4674")
            return gdf.to_dict("records")
        except Exception as e:
            return [{"error": f"Parse failed: {e}"}]

    async def transform_data(self, data: list[dict], dataset: dict) -> list[dict]:
        transformed = []
        for row in data:
            if "error" in row:
                continue
            geom = row.get("geometry")
            # Support both IBGE format (CD_MUN, NM_MUN, SIGLA_UF) and geodata-br format (id, name)
            code = row.get("CD_MUN", row.get("codigo", row.get("id", "")))
            name = row.get("NM_MUN", row.get("nome", row.get("name", "")))
            uf = row.get("SIGLA_UF", row.get("uf", ""))

            if not code or not geom:
                continue

            transformed.append({
                "code_muni": str(code).zfill(7),
                "name_muni": name,
                "uf": uf,
                "geometry": geom,
                "metadata": {k: v for k, v in row.items() if k not in ["geometry", "CD_MUN", "NM_MUN", "SIGLA_UF", "codigo", "nome", "uf", "id", "name", "description"]}
            })
        return transformed

    async def validate_data(self, data: list[dict], dataset: dict) -> tuple[bool, list[dict]]:
        errors = []
        for row in data:
            if not row.get("code_muni") or len(row.get("code_muni", "")) != 7:
                errors.append({"row": row, "error": "Invalid municipality code"})
            if not row.get("geometry"):
                errors.append({"row": row, "error": "Missing geometry"})
        return len(errors) == 0, errors

    async def publish_data(self, data: list[dict], dataset: dict) -> dict:
        return {"published": len(data), "target": "geo.municipality_boundaries"}

    async def fetch_geometries(self, uf_code: int, level: str = "municipality") -> list[dict]:
        resources = await self.discover_resources(f"{level}_boundaries")
        for resource in resources:
            file_info = await self.download_resource(resource, f"/tmp/ibge_geo_{uf_code}_{level}.geojson")
            if file_info.get("success"):
                parsed = await self.parse_resource(file_info["file_path"], resource)
                transformed = await self.transform_data(parsed, {"external_id": f"{level}_boundaries"})
                validated, errors = await self.validate_data(transformed, {"external_id": f"{level}_boundaries"})
                if validated:
                    return transformed
        return []

    async def fetch_municipality_geometry(self, code: str) -> dict:
        url = f"{self.loc}/municipios/{code}/malha?formato=geojson"
        try:
            async with build_client() as c:
                data, _ = await get_json(c, url)
            return data
        except Exception:
            fallback_urls = [
                "https://raw.githubusercontent.com/tbrugz/geodata-br/master/geojson/geojs-100-mun.json",
                "https://raw.githubusercontent.com/tbrugz/geodata-br/master/geojson/geojs-35-mun.json",
                "https://github.com/tbrugz/geodata-br/raw/master/geojson/geojs-100-mun.json",
                "https://github.com/tbrugz/geodata-br/raw/master/geojson/geojs-35-mun.json",
                "https://raw.githubusercontent.com/ipeaGIT/geobr/master/data-raw/malhas_municipais/municipio_2022.geojson",
                "https://github.com/ipeaGIT/geobr/raw/master/data-raw/malhas_municipais/municipio_2022.geojson",
                "https://raw.githubusercontent.com/kelvins/geobr/master/data-raw/malhas_municipais/municipio_2022.geojson"
            ]
            for fallback_url in fallback_urls:
                try:
                    async with build_client() as c:
                        content, _ = await get_content(c, fallback_url)
                    import tempfile
                    with tempfile.NamedTemporaryFile(suffix=".geojson", delete=False) as tmp:
                        tmp.write(content)
                        tmp_path = tmp.name
                    try:
                        import geopandas as gpd
                        gdf = gpd.read_file(tmp_path)
                        gdf = gdf[gdf["CD_MUN"].astype(str).str.zfill(7) == code.zfill(7)]
                        return gdf.to_dict("records")[0] if len(gdf) > 0 else {}
                    finally:
                        import os
                        os.unlink(tmp_path)
                except Exception:
                    continue
            return {}

    async def fetch_regional_groups(self, uf_code: int, level: str) -> list[dict]:
        level_map = {
            "immediate": "regioes-imediatas",
            "intermediate": "regioes-intermediarias",
            "micro": "microrregioes",
            "meso": "mesorregioes",
        }
        endpoint = level_map.get(level, "municipios")
        url = f"{self.loc}/estados/{uf_code}/{endpoint}?formato=geojson"
        try:
            async with build_client() as c:
                data, _ = await get_json(c, url)
            return data
        except Exception:
            fallback_urls = {
                "immediate": [
                    "https://github.com/ipeaGIT/geobr/raw/master/data-raw/malhas_municipais/regiao_imediata_2022.geojson",
                    "https://raw.githubusercontent.com/ipeaGIT/geobr/master/data-raw/malhas_municipais/regiao_imediata_2022.geojson"
                ],
                "intermediate": [
                    "https://github.com/ipeaGIT/geobr/raw/master/data-raw/malhas_municipais/regiao_intermediaria_2022.geojson",
                    "https://raw.githubusercontent.com/ipeaGIT/geobr/master/data-raw/malhas_municipais/regiao_intermediaria_2022.geojson"
                ],
                "micro": [
                    "https://github.com/ipeaGIT/geobr/raw/master/data-raw/malhas_municipais/microrregiao_2022.geojson",
                    "https://raw.githubusercontent.com/ipeaGIT/geobr/master/data-raw/malhas_municipais/microrregiao_2022.geojson"
                ],
                "meso": [
                    "https://github.com/ipeaGIT/geobr/raw/master/data-raw/malhas_municipais/mesorregiao_2022.geojson",
                    "https://raw.githubusercontent.com/ipeaGIT/geobr/master/data-raw/malhas_municipais/mesorregiao_2022.geojson"
                ]
            }
            for fallback_url in fallback_urls.get(level, []):
                try:
                    async with build_client() as c:
                        content, _ = await get_content(c, fallback_url)
                    import tempfile
                    with tempfile.NamedTemporaryFile(suffix=".geojson", delete=False) as tmp:
                        tmp.write(content)
                        tmp_path = tmp.name
                    try:
                        import geopandas as gpd
                        gdf = gpd.read_file(tmp_path)
                        if gdf.crs != "EPSG:4674":
                            gdf = gdf.to_crs("EPSG:4674")
                        return gdf.to_dict("records")
                    finally:
                        import os
                        os.unlink(tmp_path)
                except Exception:
                    continue
            return []


register(IBGEGeoConnector())