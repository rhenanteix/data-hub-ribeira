from urllib.parse import quote

import httpx

from ..core.config import settings
from .http_client import build_client, get_json
from .period_resolver import PeriodPolicy, period_resolver, sidra_resolver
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


class IBGELocalidadesConnector:
    id = "ibge_localidades"
    name = "IBGE Localidades"
    source = "IBGE"
    kind = "api"

    def __init__(self):
        self._c = None

    async def health(self):
        try:
            async with httpx.AsyncClient(timeout=10) as c:
                r = await c.get(f"{settings.ibge_localidades_base_url}/estados/35/municipios")
                return r.status_code == 200
        except Exception:
            return False

    async def discover_metadata(self):
        c = IBGEConnector()
        data, url, _ = await c.municipalities_by_state(35)
        return {"count": len(data), "url": url}

    async def collect(self, **kwargs):
        c = IBGEConnector()
        state = kwargs.get("state", 35)
        data, url, _ = await c.municipalities_by_state(state)
        return data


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


class IBGEAgregadosConnector:
    id = "ibge_agregados"
    name = "IBGE Agregados"
    source = "IBGE"
    kind = "api"

    async def health(self):
        try:
            async with httpx.AsyncClient(timeout=10) as c:
                r = await c.get(f"{settings.ibge_agregados_base_url}/6579/metadados")
                return r.status_code == 200
        except Exception:
            return False

    async def discover_metadata(self):
        c = IBGEConnector()
        data, url, _ = await c.aggregates_metadata()
        return {"url": url}

    async def collect(self, **kwargs):
        c = IBGEConnector()
        dataset_code = kwargs.get("dataset_code", "population_estimate")
        period = kwargs.get("period", "latest")
        codes = kwargs.get("municipalities", [])

        external_id = self._get_external_id(dataset_code)
        variable_code = self._get_variable_code(dataset_code)

        if not external_id or not variable_code:
            return {"error": f"Unknown dataset: {dataset_code}"}

        policy = PeriodPolicy.LATEST if period == "latest" else PeriodPolicy.EXACT

        data, url, params = await c.fetch_with_fallback(
            external_id=external_id,
            variable_code=variable_code,
            period=period if period != "latest" else "",
            localities=codes,
            policy=policy,
        )

        return data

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


class IBGEDemographyConnector:
    id = "ibge_demography"
    name = "IBGE Demografia"
    source = "IBGE"
    kind = "api"

    async def health(self):
        return True

    async def discover_metadata(self):
        c = IBGEConnector()
        data, url, _ = await c.aggregates_metadata("6579")
        return {"url": url}

    async def collect(self, **kwargs):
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
        return data


class IBGECensusConnector:
    id = "ibge_census"
    name = "IBGE Censo"
    source = "IBGE"
    kind = "api"

    async def health(self):
        return True

    async def discover_metadata(self):
        c = IBGEConnector()
        data, url, _ = await c.aggregates_metadata("4714")
        return {"url": url}

    async def collect(self, **kwargs):
        c = IBGEConnector()
        dataset_code = kwargs.get("dataset_code", "census_population")
        period = kwargs.get("period", "2022")
        codes = kwargs.get("municipalities", [])

        variable_code = VARIABLE_MAPPING.get("4714", {}).get(dataset_code)
        if not variable_code:
            return {"error": f"Unknown census dataset: {dataset_code}"}

        policy = PeriodPolicy.EXACT

        data, url, params = await c.fetch_with_fallback(
            external_id="4714",
            variable_code=variable_code,
            period=period,
            localities=codes,
            policy=policy,
        )
        return data


class IBGEEconomyConnector:
    id = "ibge_economy"
    name = "IBGE Economia"
    source = "IBGE"
    kind = "api"

    async def health(self):
        return True

    async def discover_metadata(self):
        c = IBGEConnector()
        data, url, _ = await c.aggregates_metadata("5938")
        return {"url": url}

    async def collect(self, **kwargs):
        c = IBGEConnector()
        dataset_code = kwargs.get("dataset_code", "municipality_gdp")
        period = kwargs.get("period", "latest")
        codes = kwargs.get("municipalities", [])

        variable_code = VARIABLE_MAPPING.get("5938", {}).get(dataset_code)
        if not variable_code:
            return {"error": f"Unknown economy dataset: {dataset_code}"}

        policy = PeriodPolicy.LATEST if period == "latest" else PeriodPolicy.EXACT

        data, url, params = await c.fetch_with_fallback(
            external_id="5938",
            variable_code=variable_code,
            period=period if period != "latest" else "",
            localities=codes,
            policy=policy,
        )
        return data


register(IBGELocalidadesConnector())
register(IBGEAgregadosConnector())
register(IBGEDemographyConnector())
register(IBGECensusConnector())
register(IBGEEconomyConnector())


class IBGEGeoConnector:
    id = "ibge_geospatial"
    name = "IBGE Geoespacial"
    source = "IBGE"
    kind = "api"

    def __init__(self):
        self.loc = settings.ibge_localidades_base_url

    async def health(self):
        try:
            async with httpx.AsyncClient(timeout=10) as c:
                r = await c.get(f"{self.loc}/malhas/35?formato=geojson")
                return r.status_code == 200
        except Exception:
            return False

    async def discover_metadata(self):
        async with httpx.AsyncClient(timeout=10) as c:
            r = await c.get(f"{self.loc}/malhas?formato=geojson")
            data = r.json()
            return {"url": str(r.url), "layers": data.get("layers", [])}

    async def collect(self, **kwargs):
        state = kwargs.get("state", 35)
        level = kwargs.get("level", "municipality")
        return await self.fetch_geometries(state, level)

    async def fetch_geometries(self, uf_code: int, level: str = "municipality") -> dict:
        url = f"{self.loc}/malhas/{uf_code}?formato=geojson"
        async with build_client() as c:
            data, _ = await get_json(c, url)
        return data

    async def fetch_municipality_geometry(self, code: str) -> dict:
        url = f"{self.loc}/municipios/{code}/malha?formato=geojson"
        async with build_client() as c:
            data, _ = await get_json(c, url)
        return data

    async def fetch_regional_groups(self, uf_code: int, level: str) -> dict:
        level_map = {
            "immediate": "regioes-imediatas",
            "intermediate": "regioes-intermediarias",
            "micro": "microrregioes",
            "meso": "mesorregioes",
        }
        endpoint = level_map.get(level, "municipios")
        url = f"{self.loc}/estados/{uf_code}/{endpoint}?formato=geojson"
        async with build_client() as c:
            data, _ = await get_json(c, url)
        return data


register(IBGEGeoConnector())