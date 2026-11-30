import mimetypes
import shutil
from datetime import datetime
from pathlib import Path
from typing import BinaryIO, Optional

import aiofiles

from .base import StorageBackend, StorageObject
from .checksum import calculate_sha256, calculate_sha256_stream, verify_checksum
from ..core.config import settings


class LocalFilesystemStorageBackend(StorageBackend):
    def __init__(self, base_path: Optional[str] = None):
        self.base_path = Path(base_path or settings.storage_local_path)
        self.base_path.mkdir(parents=True, exist_ok=True)

    def _get_object_path(self, bucket: str, key: str) -> Path:
        return self.base_path / bucket / key

    def _get_metadata_path(self, bucket: str, key: str) -> Path:
        return self.base_path / bucket / f".{key}.meta"

    def _guess_content_type(self, key: str) -> str:
        content_type, _ = mimetypes.guess_type(key)
        return content_type or "application/octet-stream"

    async def put_object(
        self,
        bucket: str,
        key: str,
        data: bytes,
        content_type: str = "application/octet-stream",
        metadata: Optional[dict] = None,
    ) -> StorageObject:
        checksum = calculate_sha256(data)
        if content_type == "application/octet-stream":
            content_type = self._guess_content_type(key)

        object_path = self._get_object_path(bucket, key)
        object_path.parent.mkdir(parents=True, exist_ok=True)

        async with aiofiles.open(object_path, "wb") as f:
            await f.write(data)

        meta = {
            "checksum": checksum,
            "content_type": content_type,
            "size": len(data),
            "metadata": metadata or {},
        }
        meta_path = self._get_metadata_path(bucket, key)
        meta_path.parent.mkdir(parents=True, exist_ok=True)
        async with aiofiles.open(meta_path, "w") as f:
            import json
            await f.write(json.dumps(meta))

        stat = object_path.stat()
        return StorageObject(
            bucket=bucket,
            key=key,
            size=stat.st_size,
            checksum=checksum,
            content_type=content_type,
            last_modified=datetime.fromtimestamp(stat.st_mtime),
            metadata=metadata or {},
        )

    async def get_object(self, bucket: str, key: str) -> bytes:
        object_path = self._get_object_path(bucket, key)
        if not object_path.exists():
            raise FileNotFoundError(f"Object not found: {bucket}/{key}")
        async with aiofiles.open(object_path, "rb") as f:
            return await f.read()

    async def get_object_stream(self, bucket: str, key: str) -> BinaryIO:
        object_path = self._get_object_path(bucket, key)
        if not object_path.exists():
            raise FileNotFoundError(f"Object not found: {bucket}/{key}")
        return open(object_path, "rb")

    async def head_object(self, bucket: str, key: str) -> Optional[StorageObject]:
        object_path = self._get_object_path(bucket, key)
        meta_path = self._get_metadata_path(bucket, key)

        if not object_path.exists():
            return None

        import json
        metadata = {}
        checksum = ""
        content_type = self._guess_content_type(key)
        if meta_path.exists():
            async with aiofiles.open(meta_path, "r") as f:
                meta = json.loads(await f.read())
                checksum = meta.get("checksum", "")
                content_type = meta.get("content_type", content_type)
                metadata = meta.get("metadata", {})

        stat = object_path.stat()
        return StorageObject(
            bucket=bucket,
            key=key,
            size=stat.st_size,
            checksum=checksum,
            content_type=content_type,
            last_modified=datetime.fromtimestamp(stat.st_mtime),
            metadata=metadata,
        )

    async def exists(self, bucket: str, key: str) -> bool:
        object_path = self._get_object_path(bucket, key)
        return object_path.exists()

    async def delete_object(self, bucket: str, key: str) -> bool:
        object_path = self._get_object_path(bucket, key)
        meta_path = self._get_metadata_path(bucket, key)

        if not object_path.exists():
            return False

        object_path.unlink()
        if meta_path.exists():
            meta_path.unlink()

        try:
            object_path.parent.rmdir()
        except OSError:
            pass

        return True

    async def verify_integrity(self, bucket: str, key: str, expected_checksum: str) -> bool:
        object_path = self._get_object_path(bucket, key)
        meta_path = self._get_metadata_path(bucket, key)

        if not object_path.exists():
            return False

        import json
        if meta_path.exists():
            async with aiofiles.open(meta_path, "r") as f:
                meta = json.loads(await f.read())
                stored_checksum = meta.get("checksum", "")
                if stored_checksum:
                    return stored_checksum == expected_checksum

        data = await self.get_object(bucket, key)
        return verify_checksum(data, expected_checksum)

    async def list_objects(self, bucket: str, prefix: str = "") -> list[StorageObject]:
        objects = []
        bucket_path = self.base_path / bucket
        if not bucket_path.exists():
            return objects

        for object_path in bucket_path.rglob("*"):
            if object_path.is_file() and not object_path.name.startswith("."):
                relative_key = object_path.relative_to(bucket_path).as_posix()
                if relative_key.startswith(prefix):
                    obj = await self.head_object(bucket, relative_key)
                    if obj:
                        objects.append(obj)
        return objects