from typing import Protocol


class Connector(Protocol):
    id: str
    name: str
    source: str
    kind: str

    async def health(self) -> bool: ...
    async def discover_metadata(self) -> dict: ...
    async def collect(self, **kwargs) -> list[dict]: ...
