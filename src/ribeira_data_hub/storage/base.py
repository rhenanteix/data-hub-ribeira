from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime
from typing import BinaryIO, Optional


@dataclass(frozen=True)
class StorageObject:
    bucket: str
    key: str
    size: int
    checksum: str
    content_type: str
    last_modified: datetime
    metadata: dict


class StorageBackend(ABC):
    @abstractmethod
    async def put_object(
        self,
        bucket: str,
        key: str,
        data: bytes,
        content_type: str = "application/octet-stream",
        metadata: Optional[dict] = None,
    ) -> StorageObject:
        pass

    @abstractmethod
    async def get_object(self, bucket: str, key: str) -> bytes:
        pass

    @abstractmethod
    async def get_object_stream(self, bucket: str, key: str) -> BinaryIO:
        pass

    @abstractmethod
    async def head_object(self, bucket: str, key: str) -> Optional[StorageObject]:
        pass

    @abstractmethod
    async def exists(self, bucket: str, key: str) -> bool:
        pass

    @abstractmethod
    async def delete_object(self, bucket: str, key: str) -> bool:
        pass

    @abstractmethod
    async def verify_integrity(self, bucket: str, key: str, expected_checksum: str) -> bool:
        pass

    @abstractmethod
    async def list_objects(self, bucket: str, prefix: str = "") -> list[StorageObject]:
        pass