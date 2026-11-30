from ..core.config import settings
from .http_client import build_client, get_json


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
