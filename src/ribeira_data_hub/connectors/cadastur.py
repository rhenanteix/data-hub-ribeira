import httpx

from .registry.registry import register


class CadasturConnector:
    id = "cadastur"
    name = "Cadastur"
    source = "MTUR"
    kind = "ckan"

    async def health(self):
        try:
            async with httpx.AsyncClient(timeout=10) as c:
                r = await c.get(
                    "https://dados.turismo.gov.br/api/3/action/package_search?q=cadastur&rows=1"
                )
                return r.status_code == 200
        except Exception:
            return False

    async def discover_metadata(self):
        async with httpx.AsyncClient(timeout=30) as c:
            r = await c.get(
                "https://dados.turismo.gov.br/api/3/action/package_search?q=cadastur&rows=50"
            )
            r.raise_for_status()
            return r.json()

    async def collect(self, **kwargs):
        return []


register(CadasturConnector())
