import hashlib
from pathlib import Path


def calculate_sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


async def calculate_sha256_stream(stream) -> str:
    hasher = hashlib.sha256()
    while chunk := await stream.read(8192):
        hasher.update(chunk)
    return hasher.hexdigest()


def calculate_sha256_file(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(8192):
            hasher.update(chunk)
    return hasher.hexdigest()


def verify_checksum(data: bytes, expected: str) -> bool:
    return calculate_sha256(data) == expected