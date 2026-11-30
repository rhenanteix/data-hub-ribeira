from typing import Protocol
from pydantic import BaseModel, Field
from typing import Optional, Dict, Any, List


class ConnectorConfig(BaseModel):
    connector_id: str
    name: str
    source: str
    kind: str
    base_url: Optional[str] = None
    auth_type: str = "none"
    auth_config: Dict[str, Any] = Field(default_factory=dict)
    supported_datasets: List[str] = Field(default_factory=list)
    discovery_strategy: Dict[str, Any] = Field(default_factory=dict)
    download_strategy: Dict[str, Any] = Field(default_factory=dict)
    parsing_strategy: Dict[str, Any] = Field(default_factory=dict)
    transformation_strategy: Dict[str, Any] = Field(default_factory=dict)
    validation_strategy: Dict[str, Any] = Field(default_factory=dict)
    publication_strategy: Dict[str, Any] = Field(default_factory=dict)
    rate_limit_rpm: int = 60
    timeout_seconds: int = 30
    retry_policy: Dict[str, Any] = Field(default_factory=lambda: {
        "max_retries": 3,
        "retry_delay_seconds": 60,
        "exponential_backoff": True
    })
    license: Optional[str] = None
    health_status: str = "unknown"
    metadata: Dict[str, Any] = Field(default_factory=dict)
    is_active: bool = True


class Connector(Protocol):
    config: ConnectorConfig

    async def health(self) -> bool: ...
    async def discover_metadata(self) -> dict: ...
    async def collect(self, **kwargs) -> list[dict]: ...
    async def discover_datasets(self) -> list[dict]: ...
    async def discover_resources(self, dataset_external_id: str) -> list[dict]: ...
    async def download_resource(self, resource: dict, target_path: str) -> dict: ...
    async def parse_resource(self, file_path: str, resource: dict) -> list[dict]: ...
    async def transform_data(self, data: list[dict], dataset: dict) -> list[dict]: ...
    async def validate_data(self, data: list[dict], dataset: dict) -> tuple[bool, list[dict]]: ...
    async def publish_data(self, data: list[dict], dataset: dict) -> dict: ...
