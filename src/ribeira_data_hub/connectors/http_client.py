import httpx

from ..core.config import settings


def build_client() -> httpx.AsyncClient:
    return httpx.AsyncClient(
        timeout=httpx.Timeout(settings.http_connect_timeout, read=settings.http_read_timeout),
        headers={"User-Agent": "ribeira-data-hub/0.1.0"},
        follow_redirects=True,
    )


async def get_json(client: httpx.AsyncClient, url: str, params=None):
    r = await client.get(url, params=params)
    r.raise_for_status()
    if len(r.content) > 5_000_000:
        raise ValueError("response too large")
    return r.json(), r


async def get_content(client: httpx.AsyncClient, url: str, params=None):
    r = await client.get(url, params=params)
    r.raise_for_status()
    if len(r.content) > 50_000_000:
        raise ValueError("response too large")
    return r.content, r
