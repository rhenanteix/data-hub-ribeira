from typing import Optional
from ..registry.base import Connector, ConnectorConfig


_REGISTRY: dict[str, Connector] = {}
_CONFIGS: dict[str, ConnectorConfig] = {}


def register(connector: Connector) -> Connector:
    _REGISTRY[connector.config.connector_id] = connector
    _CONFIGS[connector.config.connector_id] = connector.config
    return connector


def get(connector_id: str) -> Optional[Connector]:
    return _REGISTRY.get(connector_id)


def get_config(connector_id: str) -> Optional[ConnectorConfig]:
    return _CONFIGS.get(connector_id)


def all_connectors() -> list[Connector]:
    return list(_REGISTRY.values())


def all_configs() -> list[ConnectorConfig]:
    return list(_CONFIGS.values())


def get_by_source(source: str) -> list[Connector]:
    return [c for c in _REGISTRY.values() if c.config.source == source]


def get_by_kind(kind: str) -> list[Connector]:
    return [c for c in _REGISTRY.values() if c.config.kind == kind]


async def health_check_all() -> dict[str, bool]:
    results = {}
    for cid, c in _REGISTRY.items():
        try:
            results[cid] = await c.health()
        except Exception:
            results[cid] = False
    return results
