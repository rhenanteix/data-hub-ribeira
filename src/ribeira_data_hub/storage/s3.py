import mimetypes
from datetime import datetime
from typing import Optional

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from .base import StorageBackend, StorageObject
from .checksum import calculate_sha256, verify_checksum
from ..core.config import settings


class S3StorageBackend(StorageBackend):
    def __init__(self):
        self._client = None
        self._endpoint_url = settings.s3_endpoint_url
        self._region = settings.s3_region
        self._access_key = settings.s3_access_key_id
        self._secret_key = settings.s3_secret_access_key
        self._use_ssl = settings.s3_use_ssl

    @property
    def client(self):
        if self._client is None:
            self._client = boto3.client(
                "s3",
                endpoint_url=self._endpoint_url,
                region_name=self._region,
                aws_access_key_id=self._access_key,
                aws_secret_access_key=self._secret_key,
                use_ssl=self._use_ssl,
                config=Config(signature_version="s3v4"),
            )
        return self._client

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

        extra_args = {
            "ContentType": content_type,
            "Metadata": {k: str(v) for k, v in (metadata or {}).items()},
            "ChecksumSHA256": checksum,
        }

        self.client.put_object(Bucket=bucket, Key=key, Body=data, **extra_args)

        head = self.client.head_object(Bucket=bucket, Key=key)
        return StorageObject(
            bucket=bucket,
            key=key,
            size=head["ContentLength"],
            checksum=checksum,
            content_type=head.get("ContentType", content_type),
            last_modified=head["LastModified"],
            metadata=head.get("Metadata", {}),
        )

    async def get_object(self, bucket: str, key: str) -> bytes:
        response = self.client.get_object(Bucket=bucket, Key=key)
        data = response["Body"].read()
        return data

    async def get_object_stream(self, bucket: str, key: str):
        response = self.client.get_object(Bucket=bucket, Key=key)
        return response["Body"]

    async def head_object(self, bucket: str, key: str) -> Optional[StorageObject]:
        try:
            head = self.client.head_object(Bucket=bucket, Key=key)
            checksum = head.get("Metadata", {}).get("checksum", "")
            if not checksum and "ChecksumSHA256" in head:
                checksum = head["ChecksumSHA256"]
            return StorageObject(
                bucket=bucket,
                key=key,
                size=head["ContentLength"],
                checksum=checksum,
                content_type=head.get("ContentType", "application/octet-stream"),
                last_modified=head["LastModified"],
                metadata=head.get("Metadata", {}),
            )
        except ClientError as e:
            if e.response["Error"]["Code"] == "404":
                return None
            raise

    async def exists(self, bucket: str, key: str) -> bool:
        try:
            self.client.head_object(Bucket=bucket, Key=key)
            return True
        except ClientError as e:
            if e.response["Error"]["Code"] == "404":
                return False
            raise

    async def delete_object(self, bucket: str, key: str) -> bool:
        try:
            self.client.delete_object(Bucket=bucket, Key=key)
            return True
        except ClientError as e:
            if e.response["Error"]["Code"] == "404":
                return False
            raise

    async def verify_integrity(self, bucket: str, key: str, expected_checksum: str) -> bool:
        try:
            head = self.client.head_object(Bucket=bucket, Key=key)
            stored_checksum = head.get("Metadata", {}).get("checksum", "")
            if not stored_checksum and "ChecksumSHA256" in head:
                stored_checksum = head["ChecksumSHA256"]
            if stored_checksum:
                return stored_checksum == expected_checksum
            data = await self.get_object(bucket, key)
            return verify_checksum(data, expected_checksum)
        except ClientError:
            return False

    async def list_objects(self, bucket: str, prefix: str = "") -> list[StorageObject]:
        objects = []
        paginator = self.client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                head = self.client.head_object(Bucket=bucket, Key=obj["Key"])
                checksum = head.get("Metadata", {}).get("checksum", "")
                if not checksum and "ChecksumSHA256" in head:
                    checksum = head["ChecksumSHA256"]
                objects.append(
                    StorageObject(
                        bucket=bucket,
                        key=obj["Key"],
                        size=obj["Size"],
                        checksum=checksum,
                        content_type=head.get("ContentType", "application/octet-stream"),
                        last_modified=obj["LastModified"],
                        metadata=head.get("Metadata", {}),
                    )
                )
        return objects