_REGISTRY: dict[str, object] = {}


def register(connector):
    _REGISTRY[connector.id] = connector
    return connector


def get(connector_id: str):
    return _REGISTRY.get(connector_id)


def all_connectors():
    return list(_REGISTRY.values())
