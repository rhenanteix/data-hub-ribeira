from typing import Optional

from .base import StorageBackend, StorageObject
from .s3 import S3StorageBackend
from .filesystem import LocalFilesystemStorageBackend
from ..core.config import settings


_storage_service: Optional["StorageService"] = None


class StorageService:
    def __init__(self):
        self._backend: Optional[StorageBackend] = None
        self._bucket = settings.s3_bucket

    @property
    def backend(self) -> StorageBackend:
        if self._backend is None:
            self._backend = self._create_backend()
        return self._backend

    def _create_backend(self) -> StorageBackend:
        if settings.storage_backend.lower() == "s3":
            return S3StorageBackend()
        elif settings.storage_backend.lower() == "filesystem":
            return LocalFilesystemStorageBackend()
        else:
            raise ValueError(f"Unknown storage backend: {settings.storage_backend}")

    @property
    def bucket(self) -> str:
        return self._bucket

    async def put_object(
        self,
        key: str,
        data: bytes,
        content_type: str = "application/octet-stream",
        metadata: Optional[dict] = None,
        bucket: Optional[str] = None,
    ) -> StorageObject:
        return await self.backend.put_object(
            bucket=bucket or self._bucket,
            key=key,
            data=data,
            content_type=content_type,
            metadata=metadata,
        )

    async def get_object(self, key: str, bucket: Optional[str] = None) -> bytes:
        return await self.backend.get_object(bucket=bucket or self._bucket, key=key)

    async def get_object_stream(self, key: str, bucket: Optional[str] = None):
        return await self.backend.get_object_stream(bucket=bucket or self._bucket, key=key)

    async def head_object(self, key: str, bucket: Optional[str] = None) -> Optional[StorageObject]:
        return await self.backend.head_object(bucket=bucket or self._bucket, key=key)

    async def exists(self, key: str, bucket: Optional[str] = None) -> bool:
        return await self.backend.exists(bucket=bucket or self._bucket, key=key)

    async def delete_object(self, key: str, bucket: Optional[str] = None) -> bool:
        return await self.backend.delete_object(bucket=bucket or self._bucket, key=key)

    async def verify_integrity(self, key: str, expected_checksum: str, bucket: Optional[str] = None) -> bool:
        return await self.backend.verify_integrity(bucket=bucket or self._bucket, key=key, expected_checksum=expected_checksum)

    async def list_objects(self, prefix: str = "", bucket: Optional[str] = None) -> list[StorageObject]:
        return await self.backend.list_objects(bucket=bucket or self._bucket, prefix=prefix)

    def build_bronze_key(self, source: str, dataset: str, partition: str, checksum: str, extension: str = "json") -> str:
        return f"bronze/{source}/{dataset}/{partition}/{checksum}.{extension}"

    def build_silver_key(self, source: str, dataset: str, partition: str, version: str, extension: str = "parquet") -> str:
        return f"silver/{source}/{dataset}/{partition}/{version}.{extension}"

    def build_gold_key(self, dataset: str, version: str, extension: str = "parquet") -> str:
        return f"gold/{dataset}/{version}.{extension}"


def get_storage_service() -> StorageService:
    global _storage_service
    if _storage_service is None:
        _storage_service = StorageService()
    return _storage_service