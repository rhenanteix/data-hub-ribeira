import hashlib
import io
import os
import tempfile
import shutil
import zipfile
import py7zr
import rarfile
import patoolib
from pathlib import Path
from typing import Optional, AsyncGenerator, Callable
from dataclasses import dataclass
from datetime import datetime
import asyncio

import polars as pl
from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert

from ..core.config import settings
from ..core.database import SessionLocal
from ..storage.service import StorageService, get_storage_service


@dataclass
class ProcessingCheckpoint:
    resource_id: int
    dataset_id: int
    processed_bytes: int
    total_bytes: int
    processed_rows: int
    current_file: str
    batch_number: int
    last_updated: datetime
    metadata: dict


@dataclass
class ProcessingResult:
    success: bool
    rows_processed: int
    rows_failed: int
    bytes_processed: int
    checksum: str
    output_path: str
    error: Optional[str] = None
    checkpoints: list = None


class LargeDatasetProcessor:
    MAX_MEMORY_MB = 512
    BATCH_SIZE = 10000
    MAX_FILE_SIZE_GB = 10

    def __init__(self):
        self.storage = get_storage_service()
        self.checkpoints = {}

    async def process_resource(
        self,
        resource_id: int,
        dataset_id: int,
        download_url: str,
        format: str,
        compression: str = "none",
        transform_fn: Optional[Callable] = None,
        validate_fn: Optional[Callable] = None,
        territory_filter: Optional[list[str]] = None,
        resume_from_checkpoint: bool = True
    ) -> ProcessingResult:
        temp_dir = tempfile.mkdtemp(prefix=f"proc_{resource_id}_")
        try:
            file_path = await self._download_with_checksum(download_url, temp_dir)
            if not file_path:
                return ProcessingResult(False, 0, 0, 0, "", "", "Download failed")

            file_size = os.path.getsize(file_path)
            if file_size > self.MAX_FILE_SIZE_GB * 1024 * 1024 * 1024:
                return ProcessingResult(False, 0, 0, 0, "", "", f"File too large: {file_size} bytes")

            extracted_files = await self._safe_extract(file_path, temp_dir, compression)
            if not extracted_files:
                return ProcessingResult(False, 0, 0, 0, "", "", "Extraction failed")

            checkpoint = None
            if resume_from_checkpoint:
                checkpoint = await self._load_checkpoint(resource_id)

            total_rows = 0
            total_failed = 0
            total_bytes = 0
            batch_num = checkpoint.batch_number if checkpoint else 0

            for extracted_file in extracted_files:
                if checkpoint and extracted_file != checkpoint.current_file:
                    continue

                result = await self._process_file(
                    extracted_file,
                    format,
                    transform_fn,
                    validate_fn,
                    territory_filter,
                    checkpoint if checkpoint and extracted_file == checkpoint.current_file else None
                )

                total_rows += result.rows_processed
                total_failed += result.rows_failed
                total_bytes += result.bytes_processed

                checkpoint = ProcessingCheckpoint(
                    resource_id=resource_id,
                    dataset_id=dataset_id,
                    processed_bytes=total_bytes,
                    total_bytes=file_size,
                    processed_rows=total_rows,
                    current_file=extracted_file,
                    batch_number=batch_num,
                    last_updated=datetime.utcnow(),
                    metadata={}
                )
                await self._save_checkpoint(checkpoint)
                batch_num += 1

            final_checksum = await self._compute_final_checksum(extracted_files)
            output_path = await self._store_processed_data(extracted_files, dataset_id, resource_id)

            await self._clear_checkpoint(resource_id)

            return ProcessingResult(
                success=True,
                rows_processed=total_rows,
                rows_failed=total_failed,
                bytes_processed=total_bytes,
                checksum=final_checksum,
                output_path=output_path
            )

        except Exception as e:
            return ProcessingResult(False, 0, 0, 0, "", "", str(e))
        finally:
            shutil.rmtree(temp_dir, ignore_errors=True)

    async def _download_with_checksum(self, url: str, temp_dir: str) -> Optional[str]:
        import httpx
        from ..connectors.http_client import build_client, get_content

        filename = url.split("/")[-1].split("?")[0] or "download"
        file_path = os.path.join(temp_dir, filename)

        try:
            async with build_client() as c:
                content, _ = await get_content(c, url)

            with open(file_path, "wb") as f:
                f.write(content)

            return file_path
        except Exception:
            return None

    async def _safe_extract(self, file_path: str, temp_dir: str, compression: str) -> list[str]:
        extracted = []
        filename = os.path.basename(file_path).lower()

        try:
            if filename.endswith(".zip") or compression == "zip":
                extracted = await self._extract_zip(file_path, temp_dir)
            elif filename.endswith(".7z") or compression == "7z":
                extracted = await self._extract_7z(file_path, temp_dir)
            elif filename.endswith(".rar") or compression == "rar":
                extracted = await self._extract_rar(file_path, temp_dir)
            elif filename.endswith((".tar", ".tar.gz", ".tgz", ".tar.bz2", ".tbz2")):
                extracted = await self._extract_tar(file_path, temp_dir)
            else:
                extracted = [file_path]

            safe_extracted = []
            for f in extracted:
                if self._is_safe_path(f, temp_dir):
                    safe_extracted.append(f)
                else:
                    raise ValueError(f"Path traversal detected: {f}")

            return safe_extracted

        except Exception as e:
            raise ValueError(f"Extraction failed: {e}")

    def _is_safe_path(self, path: str, base_dir: str) -> bool:
        try:
            real_path = os.path.realpath(path)
            real_base = os.path.realpath(base_dir)
            return real_path.startswith(real_base)
        except Exception:
            return False

    async def _extract_zip(self, file_path: str, temp_dir: str) -> list[str]:
        extracted = []
        with zipfile.ZipFile(file_path, "r") as z:
            for member in z.namelist():
                if self._is_safe_member(member):
                    z.extract(member, temp_dir)
                    extracted.append(os.path.join(temp_dir, member))
        return extracted

    async def _extract_7z(self, file_path: str, temp_dir: str) -> list[str]:
        extracted = []
        with py7zr.SevenZipFile(file_path, "r") as z:
            z.extractall(path=temp_dir)
            for root, dirs, files in os.walk(temp_dir):
                for f in files:
                    extracted.append(os.path.join(root, f))
        return extracted

    async def _extract_rar(self, file_path: str, temp_dir: str) -> list[str]:
        extracted = []
        with rarfile.RarFile(file_path, "r") as z:
            z.extractall(path=temp_dir)
            for root, dirs, files in os.walk(temp_dir):
                for f in files:
                    extracted.append(os.path.join(root, f))
        return extracted

    async def _extract_tar(self, file_path: str, temp_dir: str) -> list[str]:
        extracted = []
        patoolib.extract_archive(file_path, outdir=temp_dir)
        for root, dirs, files in os.walk(temp_dir):
            for f in files:
                extracted.append(os.path.join(root, f))
        return extracted

    def _is_safe_member(self, member: str) -> bool:
        if member.startswith("/") or ".." in member:
            return False
        if os.path.isabs(member):
            return False
        return True

    async def _process_file(
        self,
        file_path: str,
        format: str,
        transform_fn: Optional[Callable],
        validate_fn: Optional[Callable],
        territory_filter: Optional[list[str]],
        checkpoint: Optional[ProcessingCheckpoint]
    ) -> ProcessingResult:
        rows_processed = 0
        rows_failed = 0
        bytes_processed = 0
        batch_num = checkpoint.batch_number if checkpoint else 0

        try:
            if format in ["csv", "txt"]:
                result = await self._process_csv(file_path, transform_fn, validate_fn, territory_filter, checkpoint)
            elif format in ["xlsx", "xls"]:
                result = await self._process_excel(file_path, transform_fn, validate_fn, territory_filter)
            elif format == "json":
                result = await self._process_json(file_path, transform_fn, validate_fn, territory_filter)
            elif format == "geojson":
                result = await self._process_geojson(file_path, transform_fn, validate_fn, territory_filter)
            elif format == "parquet":
                result = await self._process_parquet(file_path, transform_fn, validate_fn, territory_filter)
            else:
                return ProcessingResult(False, 0, 0, 0, "", "", f"Unsupported format: {format}")

            return result

        except Exception as e:
            return ProcessingResult(False, 0, 0, 0, "", "", str(e))

    async def _process_csv(
        self,
        file_path: str,
        transform_fn: Optional[Callable],
        validate_fn: Optional[Callable],
        territory_filter: Optional[list[str]],
        checkpoint: Optional[ProcessingCheckpoint]
    ) -> ProcessingResult:
        rows_processed = 0
        rows_failed = 0
        bytes_processed = 0

        try:
            df = pl.scan_csv(
                file_path,
                encoding="latin1",
                separator=";",
                infer_schema_length=10000,
                low_memory=True
            )

            if territory_filter:
                muni_col = self._detect_municipality_column(df.collect().columns)
                if muni_col:
                    df = df.filter(pl.col(muni_col).cast(pl.Utf8).str.zfill(7).is_in(territory_filter))

            if checkpoint and checkpoint.batch_number > 0:
                df = df.slice(checkpoint.batch_number * self.BATCH_SIZE, self.BATCH_SIZE)

            stream = df.collect(streaming=True).iter_slices(n_rows=self.BATCH_SIZE)

            for batch in stream:
                batch_rows = batch.to_dicts()
                if transform_fn:
                    batch_rows = [transform_fn(row) for row in batch_rows]

                if validate_fn:
                    validated = []
                    for row in batch_rows:
                        valid, errors = validate_fn(row)
                        if valid:
                            validated.append(row)
                        else:
                            rows_failed += 1
                    batch_rows = validated

                rows_processed += len(batch_rows)
                bytes_processed += batch.estimated_size()

                if rows_processed % (self.BATCH_SIZE * 10) == 0:
                    await asyncio.sleep(0)

            return ProcessingResult(True, rows_processed, rows_failed, bytes_processed, "", file_path)

        except Exception as e:
            return ProcessingResult(False, rows_processed, rows_failed, bytes_processed, "", "", str(e))

    async def _process_excel(
        self,
        file_path: str,
        transform_fn: Optional[Callable],
        validate_fn: Optional[Callable],
        territory_filter: Optional[list[str]]
    ) -> ProcessingResult:
        import openpyxl
        rows_processed = 0
        rows_failed = 0

        try:
            wb = openpyxl.load_workbook(file_path, read_only=True, data_only=True)
            ws = wb.active

            headers = [cell.value for cell in next(ws.iter_rows(max_row=1))]
            muni_col_idx = self._detect_municipality_column(headers)

            for row in ws.iter_rows(min_row=2, values_only=True):
                row_dict = dict(zip(headers, row))

                if territory_filter and muni_col_idx is not None:
                    muni_val = str(row[muni_col_idx] or "").zfill(7)
                    if muni_val not in territory_filter:
                        continue

                if transform_fn:
                    row_dict = transform_fn(row_dict)

                if validate_fn:
                    valid, errors = validate_fn(row_dict)
                    if not valid:
                        rows_failed += 1
                        continue

                rows_processed += 1

                if rows_processed % (self.BATCH_SIZE * 10) == 0:
                    await asyncio.sleep(0)

            wb.close()
            bytes_processed = os.path.getsize(file_path)
            return ProcessingResult(True, rows_processed, rows_failed, bytes_processed, "", file_path)

        except Exception as e:
            return ProcessingResult(False, rows_processed, rows_failed, 0, "", "", str(e))

    async def _process_json(
        self,
        file_path: str,
        transform_fn: Optional[Callable],
        validate_fn: Optional[Callable],
        territory_filter: Optional[list[str]]
    ) -> ProcessingResult:
        import json
        rows_processed = 0
        rows_failed = 0

        try:
            with open(file_path, "r", encoding="utf-8") as f:
                data = json.load(f)

            items = data if isinstance(data, list) else data.get("items", data.get("data", [data]))

            for item in items:
                if territory_filter:
                    muni_val = str(item.get("municipality_code", item.get("CD_MUNICIPIO", item.get("cod_ibge", "")))).zfill(7)
                    if muni_val not in territory_filter:
                        continue

                if transform_fn:
                    item = transform_fn(item)

                if validate_fn:
                    valid, errors = validate_fn(item)
                    if not valid:
                        rows_failed += 1
                        continue

                rows_processed += 1

            bytes_processed = os.path.getsize(file_path)
            return ProcessingResult(True, rows_processed, rows_failed, bytes_processed, "", file_path)

        except Exception as e:
            return ProcessingResult(False, rows_processed, rows_failed, 0, "", "", str(e))

    async def _process_geojson(
        self,
        file_path: str,
        transform_fn: Optional[Callable],
        validate_fn: Optional[Callable],
        territory_filter: Optional[list[str]]
    ) -> ProcessingResult:
        try:
            import geopandas as gpd
            gdf = gpd.read_file(file_path)

            rows_processed = 0
            rows_failed = 0

            for _, row in gdf.iterrows():
                item = row.to_dict()
                if territory_filter:
                    muni_val = str(item.get("CD_MUN", item.get("codigo", ""))).zfill(7)
                    if muni_val not in territory_filter:
                        continue

                if transform_fn:
                    item = transform_fn(item)

                if validate_fn:
                    valid, errors = validate_fn(item)
                    if not valid:
                        rows_failed += 1
                        continue

                rows_processed += 1

            bytes_processed = os.path.getsize(file_path)
            return ProcessingResult(True, rows_processed, rows_failed, bytes_processed, "", file_path)

        except Exception as e:
            return ProcessingResult(False, 0, 0, 0, "", "", str(e))

    async def _process_parquet(
        self,
        file_path: str,
        transform_fn: Optional[Callable],
        validate_fn: Optional[Callable],
        territory_filter: Optional[list[str]]
    ) -> ProcessingResult:
        try:
            df = pl.scan_parquet(file_path)

            if territory_filter:
                muni_col = self._detect_municipality_column(df.collect().columns)
                if muni_col:
                    df = df.filter(pl.col(muni_col).cast(pl.Utf8).str.zfill(7).is_in(territory_filter))

            stream = df.collect(streaming=True).iter_slices(n_rows=self.BATCH_SIZE)

            rows_processed = 0
            rows_failed = 0

            for batch in stream:
                batch_rows = batch.to_dicts()
                if transform_fn:
                    batch_rows = [transform_fn(row) for row in batch_rows]

                if validate_fn:
                    validated = []
                    for row in batch_rows:
                        valid, errors = validate_fn(row)
                        if valid:
                            validated.append(row)
                        else:
                            rows_failed += 1
                    batch_rows = validated

                rows_processed += len(batch_rows)

            bytes_processed = os.path.getsize(file_path)
            return ProcessingResult(True, rows_processed, rows_failed, bytes_processed, "", file_path)

        except Exception as e:
            return ProcessingResult(False, 0, 0, 0, "", "", str(e))

    def _detect_municipality_column(self, columns: list[str]) -> Optional[str]:
        candidates = [
            "municipality_code", "CD_MUNICIPIO", "CO_MUNICIPIO", "cod_ibge",
            "codigo_ibge", "MUNICIPIO", "CD_MUN", "CO_MUN", "codigo"
        ]
        for c in candidates:
            if c in columns:
                return c
        for c in columns:
            if "municip" in c.lower() or "muni" in c.lower():
                return c
        return None

    async def _compute_final_checksum(self, files: list[str]) -> str:
        hasher = hashlib.sha256()
        for f in sorted(files):
            if os.path.exists(f):
                with open(f, "rb") as fp:
                    for chunk in iter(lambda: fp.read(8192), b""):
                        hasher.update(chunk)
        return hasher.hexdigest()

    async def _store_processed_data(self, files: list[str], dataset_id: int, resource_id: int) -> str:
        import uuid
        output_key = f"processed/{dataset_id}/{resource_id}/{uuid.uuid4()}.parquet"

        all_data = []
        for f in files:
            if f.endswith(".parquet"):
                df = pl.read_parquet(f)
                all_data.append(df)
            elif f.endswith(".csv"):
                df = pl.read_csv(f)
                all_data.append(df)

        if all_data:
            combined = pl.concat(all_data)
            temp_output = f"/tmp/combined_{dataset_id}_{resource_id}.parquet"
            combined.write_parquet(temp_output, compression="zstd")
            await self.storage.upload_file(temp_output, output_key)
            os.unlink(temp_output)

        return output_key

    async def _save_checkpoint(self, checkpoint: ProcessingCheckpoint):
        self.checkpoints[checkpoint.resource_id] = checkpoint

        async with SessionLocal() as session:
            await session.execute(text("""
                INSERT INTO catalog.processing_checkpoints (resource_id, dataset_id, processed_bytes, total_bytes, processed_rows, current_file, batch_number, metadata)
                VALUES (:resource_id, :dataset_id, :processed_bytes, :total_bytes, :processed_rows, :current_file, :batch_number, :metadata)
                ON CONFLICT (resource_id) DO UPDATE SET
                    processed_bytes = EXCLUDED.processed_bytes,
                    total_bytes = EXCLUDED.total_bytes,
                    processed_rows = EXCLUDED.processed_rows,
                    current_file = EXCLUDED.current_file,
                    batch_number = EXCLUDED.batch_number,
                    metadata = EXCLUDED.metadata,
                    last_updated = now()
            """), {
                "resource_id": checkpoint.resource_id,
                "dataset_id": checkpoint.dataset_id,
                "processed_bytes": checkpoint.processed_bytes,
                "total_bytes": checkpoint.total_bytes,
                "processed_rows": checkpoint.processed_rows,
                "current_file": checkpoint.current_file,
                "batch_number": checkpoint.batch_number,
                "metadata": checkpoint.metadata
            })
            await session.commit()

    async def _load_checkpoint(self, resource_id: int) -> Optional[ProcessingCheckpoint]:
        if resource_id in self.checkpoints:
            return self.checkpoints[resource_id]

        async with SessionLocal() as session:
            result = await session.execute(text("""
                SELECT * FROM catalog.processing_checkpoints WHERE resource_id = :rid
            """), {"rid": resource_id})
            row = result.first()
            if row:
                return ProcessingCheckpoint(
                    resource_id=row.resource_id,
                    dataset_id=row.dataset_id,
                    processed_bytes=row.processed_bytes,
                    total_bytes=row.total_bytes,
                    processed_rows=row.processed_rows,
                    current_file=row.current_file,
                    batch_number=row.batch_number,
                    last_updated=row.last_updated,
                    metadata=row.metadata or {}
                )
        return None

    async def _clear_checkpoint(self, resource_id: int):
        if resource_id in self.checkpoints:
            del self.checkpoints[resource_id]

        async with SessionLocal() as session:
            await session.execute(text("DELETE FROM catalog.processing_checkpoints WHERE resource_id = :rid"), {"rid": resource_id})
            await session.commit()


large_dataset_processor = LargeDatasetProcessor()