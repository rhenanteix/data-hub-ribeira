from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field

from ..connectors.http_client import build_client, get_json
from ..core.config import settings


class PeriodPolicy(StrEnum):
    LATEST = "latest"
    EXACT = "exact"
    HISTORICAL = "historical"
    COMMON = "common"


class PeriodInfo(BaseModel):
    period: str
    available: bool
    source: str = "ibge_agregados"
    metadata: dict[str, Any] = Field(default_factory=dict)


class VariableInfo(BaseModel):
    code: str
    name: str
    unit: str
    available_periods: list[str] = Field(default_factory=list)
    dataset_code: str


class DatasetPeriodInfo(BaseModel):
    dataset_code: str
    external_id: str
    variables: dict[str, VariableInfo]
    latest_period: str | None = None
    cached_at: datetime | None = None


class PeriodResolver:
    def __init__(self, cache_ttl_seconds: int = 3600):
        self.cache_ttl_seconds = cache_ttl_seconds
        self._dataset_cache: dict[str, DatasetPeriodInfo] = {}
        self._period_cache: dict[str, list[str]] = {}
        self._variable_cache: dict[str, VariableInfo] = {}

    async def get_dataset_info(self, external_id: str) -> DatasetPeriodInfo | None:
        if external_id in self._dataset_cache:
            cached = self._dataset_cache[external_id]
            if cached.cached_at and (datetime.utcnow() - cached.cached_at).seconds < self.cache_ttl_seconds:
                return cached

        metadata, _ = await self._fetch_aggregate_metadata(external_id)
        if not metadata:
            return None

        variables = {}
        for var in metadata.get("variaveis", []):
            var_code = str(var.get("id"))
            variables[var_code] = VariableInfo(
                code=var_code,
                name=var.get("nome", ""),
                unit=var.get("unidade", ""),
                dataset_code=external_id,
            )

        periods = await self.get_available_periods(external_id)
        latest = periods[-1] if periods else None

        info = DatasetPeriodInfo(
            dataset_code=external_id,
            external_id=external_id,
            variables=variables,
            latest_period=latest,
            cached_at=datetime.utcnow(),
        )
        self._dataset_cache[external_id] = info
        return info

    async def get_available_periods(self, external_id: str) -> list[str]:
        if external_id in self._period_cache:
            return self._period_cache[external_id]

        periods_data, _ = await self._fetch_aggregate_periods(external_id)
        periods = [str(p.get("id")) for p in periods_data if p.get("id")]
        self._period_cache[external_id] = periods
        return periods

    async def get_variable_info(self, external_id: str, variable_code: str) -> VariableInfo | None:
        cache_key = f"{external_id}:{variable_code}"
        if cache_key in self._variable_cache:
            return self._variable_cache[cache_key]

        dataset_info = await self.get_dataset_info(external_id)
        if not dataset_info:
            return None

        var_info = dataset_info.variables.get(variable_code)
        if var_info:
            var_info.available_periods = await self.get_available_periods(external_id)
            self._variable_cache[cache_key] = var_info
            return var_info

        return None

    async def resolve_period(
        self,
        external_id: str,
        variable_code: str,
        policy: PeriodPolicy,
        requested_period: str | None = None,
        territory_codes: list[str] | None = None,
    ) -> PeriodInfo:
        dataset_info = await self.get_dataset_info(external_id)
        if not dataset_info:
            return PeriodInfo(
                period=requested_period or "",
                available=False,
                metadata={"error": f"Dataset {external_id} not found"},
            )

        var_info = await self.get_variable_info(external_id, variable_code)
        if not var_info:
            return PeriodInfo(
                period=requested_period or "",
                available=False,
                metadata={"error": f"Variable {variable_code} not found in dataset {external_id}"},
            )

        available_periods = var_info.available_periods

        if policy == PeriodPolicy.EXACT:
            if requested_period and requested_period in available_periods:
                return PeriodInfo(
                    period=requested_period,
                    available=True,
                    metadata={"policy": "exact", "reason": "Exact period available"},
                )
            return PeriodInfo(
                period=requested_period or "",
                available=False,
                metadata={"policy": "exact", "reason": f"Period {requested_period} not available"},
            )

        if policy == PeriodPolicy.LATEST:
            if available_periods:
                latest = available_periods[-1]
                if requested_period and requested_period != latest:
                    return PeriodInfo(
                        period=latest,
                        available=True,
                        metadata={
                            "policy": "latest",
                            "reason": f"Using latest available period {latest} instead of requested {requested_period}",
                            "requested_period": requested_period,
                        },
                    )
                return PeriodInfo(
                    period=latest,
                    available=True,
                    metadata={"policy": "latest", "reason": "Latest period available"},
                )
            return PeriodInfo(
                period="",
                available=False,
                metadata={"policy": "latest", "reason": "No periods available"},
            )

        if policy == PeriodPolicy.HISTORICAL:
            if requested_period:
                if requested_period in available_periods:
                    return PeriodInfo(
                        period=requested_period,
                        available=True,
                        metadata={"policy": "historical", "reason": "Requested historical period available"},
                    )
                return PeriodInfo(
                    period=requested_period,
                    available=False,
                    metadata={"policy": "historical", "reason": f"Period {requested_period} not in available periods"},
                )
            return PeriodInfo(
                period="",
                available=False,
                metadata={"policy": "historical", "reason": "No period specified for historical policy"},
            )

        if policy == PeriodPolicy.COMMON:
            if not territory_codes:
                return PeriodInfo(
                    period="",
                    available=False,
                    metadata={"policy": "common", "reason": "No territory codes provided for common period resolution"},
                )

            common_period = await self._find_latest_common_period(external_id, variable_code, territory_codes)
            if common_period:
                return PeriodInfo(
                    period=common_period,
                    available=True,
                    metadata={"policy": "common", "reason": f"Latest common period for territories: {common_period}"},
                )
            return PeriodInfo(
                period="",
                available=False,
                metadata={"policy": "common", "reason": "No common period found for all territories"},
            )

        return PeriodInfo(
            period="",
            available=False,
            metadata={"error": f"Unknown period policy: {policy}"},
        )

    async def _find_latest_common_period(
        self,
        external_id: str,
        variable_code: str,
        territory_codes: list[str],
    ) -> str | None:
        available_periods = await self.get_available_periods(external_id)

        for period in reversed(available_periods):
            url = f"{settings.ibge_agregados_base_url}/{external_id}/periodos/{period}/variaveis/{variable_code}"
            params = {"localidades": f"N6[{','.join(territory_codes)}]"}

            try:
                async with build_client() as client:
                    data, _ = await get_json(client, url, params=params)
                    if data and isinstance(data, list) and len(data) > 0:
                        results = data[0].get("resultados", [])
                        if results:
                            series = results[0].get("series", [])
                            found_codes = {s.get("localidade", {}).get("id") for s in series if s.get("localidade", {}).get("id")}
                            if all(tc in found_codes for tc in territory_codes):
                                return period
            except Exception:
                continue

        return None

    async def _fetch_aggregate_metadata(self, external_id: str):
        url = f"{settings.ibge_agregados_base_url}/{external_id}/metadados"
        async with build_client() as client:
            return await get_json(client, url)

    async def _fetch_aggregate_periods(self, external_id: str):
        url = f"{settings.ibge_agregados_base_url}/{external_id}/periodos"
        async with build_client() as client:
            return await get_json(client, url)


class SIDRAResolver:
    def __init__(self):
        self.base_url = "https://apisidra.ibge.gov.br/values"

    async def get_data(
        self,
        table_code: str,
        territory_level: str,
        territory_codes: list[str],
        variable_code: str,
        period: str,
    ) -> list[dict[str, Any]] | None:
        url = f"{self.base_url}/t/{table_code}/n{territory_level}/{','.join(territory_codes)}/v/{variable_code}/p/{period}"

        try:
            async with build_client() as client:
                data, response = await get_json(client, url)
                if response.status_code == 200 and data and isinstance(data, list) and len(data) > 1:
                    data[0]
                    results = []
                    for row in data[1:]:
                        if isinstance(row, dict):
                            results.append(row)
                    return results
        except Exception:
            pass
        return None


period_resolver = PeriodResolver()
sidra_resolver = SIDRAResolver()