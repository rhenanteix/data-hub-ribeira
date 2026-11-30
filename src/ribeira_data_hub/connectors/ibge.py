from ..core.config import settings
from .http_client import build_client, get_json
from .registry.registry import register


class IBGEConnector:
    def __init__(self):
        self.loc = settings.ibge_localidades_base_url
        self.agg = settings.ibge_agregados_base_url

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

    async def aggregates_metadata(self):
        url = f"{self.agg}/6579/metadados"
        async with build_client() as c:
            data, r = await get_json(c, url)
        return data, url, {}

    async def aggregates_periods(self):
        url = f"{self.agg}/6579/periodos"
        async with build_client() as c:
            data, r = await get_json(c, url)
        return data, url, {}

    async def aggregates_values(self, period: str, localities: list[str]):
        url = f"{self.agg}/6579/periodos/{period}/variaveis/9324"
        params = {"localidades": f"N6[{','.join(localities)}]"}
        async with build_client() as c:
            data, r = await get_json(c, url, params=params)
        return data, url, params


class IBGELocalidadesConnector:
    id = "ibge_localidades"
    name = "IBGE Localidades"
    source = "IBGE"
    kind = "api"

    def __init__(self):
        self._c = None

    async def health(self):
        return True

    async def discover_metadata(self):
        from .ibge import IBGEConnector

        c = IBGEConnector()
        data, url, _ = await c.municipalities_by_state(35)
        return {"count": len(data), "url": url}

    async def collect(self, **kwargs):
        from .ibge import IBGEConnector

        c = IBGEConnector()
        state = kwargs.get("state", 35)
        data, url, _ = await c.municipalities_by_state(state)
        return data


class IBGEAgregadosConnector:
    id = "ibge_agregados"
    name = "IBGE Agregados"
    source = "IBGE"
    kind = "api"

    async def health(self):
        return True

    async def discover_metadata(self):
        from .ibge import IBGEConnector

        c = IBGEConnector()
        data, url, _ = await c.aggregates_metadata()
        return {"url": url}

    async def collect(self, **kwargs):
        from .ibge import IBGEConnector

        c = IBGEConnector()
        period = kwargs.get("period", "latest")
        codes = kwargs.get("municipalities", [])
        if period == "latest":
            periods, _, _ = await c.aggregates_periods()
            period = str(periods[-1]) if isinstance(periods, list) else period
        data, url, params = await c.aggregates_values(period, codes)
        return data



register(IBGELocalidadesConnector())
register(IBGEAgregadosConnector())
