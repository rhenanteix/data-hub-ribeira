import hashlib
import json
import asyncio
from datetime import datetime
from typing import Optional
from dataclasses import dataclass

import polars as pl
from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert

from ..core.config import settings
from ..core.database import SessionLocal
from ..connectors.registry.registry import all_connectors, get_by_source
from ..connectors.registry.base import ConnectorConfig


@dataclass
class DiscoveredDataset:
    connector_id: str
    external_id: str
    name: str
    description: str
    category: str
    subcategory: str
    format: str
    compression: str
    encoding: str
    schema_definition: dict
    schema_version: str
    period_type: str
    available_periods: list
    territorial_level: str
    territorial_codes: list
    variables: list
    size_bytes: int
    checksum_sha256: str
    download_url: str
    access_type: str
    license: str
    update_frequency: str
    last_updated_at: Optional[datetime]
    metadata: dict


@dataclass
class DiscoveredResource:
    dataset_id: int
    resource_id: str
    name: str
    format: str
    size_bytes: int
    checksum_sha256: str
    download_url: str
    path_in_archive: str
    period: str
    variables: list
    schema_definition: dict
    metadata: dict


class DatasetDiscoveryEngine:
    def __init__(self):
        self.max_concurrent = 5

    async def discover_all(self, source: Optional[str] = None) -> dict:
        connectors = get_by_source(source) if source else all_connectors()
        results = {"datasets": [], "resources": [], "errors": []}

        semaphore = asyncio.Semaphore(self.max_concurrent)

        async def discover_connector(connector):
            async with semaphore:
                try:
                    datasets = await connector.discover_datasets()
                    for ds in datasets:
                        resources = await connector.discover_resources(ds["external_id"])
                        results["datasets"].append({**ds, "connector_id": connector.config.connector_id})
                        for res in resources:
                            results["resources"].append({**res, "dataset_external_id": ds["external_id"], "connector_id": connector.config.connector_id})
                except Exception as e:
                    results["errors"].append({"connector": connector.config.connector_id, "error": str(e)})

        await asyncio.gather(*[discover_connector(c) for c in connectors])
        return results

    async def discover_connector(self, connector_id: str) -> dict:
        from ..connectors.registry.registry import get
        connector = get(connector_id)
        if not connector:
            return {"error": f"Connector {connector_id} not found"}

        datasets = await connector.discover_datasets()
        results = {"datasets": [], "resources": [], "errors": []}

        for ds in datasets:
            try:
                resources = await connector.discover_resources(ds["external_id"])
                results["datasets"].append({**ds, "connector_id": connector_id})
                for res in resources:
                    results["resources"].append({**res, "dataset_external_id": ds["external_id"], "connector_id": connector_id})
            except Exception as e:
                results["errors"].append({"dataset": ds["external_id"], "error": str(e)})

        return results

    async def persist_discovery(self, discovery_result: dict) -> dict:
        stats = {"connectors": 0, "datasets": 0, "resources": 0, "updated": 0, "created": 0}

        async with SessionLocal() as session:
            for ds in discovery_result.get("datasets", []):
                connector_id = ds.get("connector_id")
                connector = await self._get_or_create_connector(session, connector_id)
                stats["connectors"] += 1

                dataset = await self._upsert_dataset(session, connector.id, ds)
                stats["datasets"] += 1
                if dataset.created_at == dataset.updated_at:
                    stats["created"] += 1
                else:
                    stats["updated"] += 1

                for res in discovery_result.get("resources", []):
                    if res.get("dataset_external_id") == ds.get("external_id"):
                        await self._upsert_resource(session, dataset.id, res)
                        stats["resources"] += 1

            await session.commit()

        return stats

    async def _get_or_create_connector(self, session, connector_id: str):
        from ..core.database import Base
        from sqlalchemy import Table, Column, String, Integer, Text, Boolean, DateTime, JSON
        from sqlalchemy.dialects.postgresql import JSONB

        result = await session.execute(
            select(text("id")).select_from(text("catalog.connectors")).where(text("connector_id = :cid"), {"cid": connector_id})
        )
        row = result.first()
        if row:
            return type("obj", (object,), {"id": row[0]})()

        stmt = pg_insert(text("catalog.connectors")).values(
            connector_id=connector_id,
            name=connector_id,
            source=connector_id.split("_")[0].upper(),
            kind="api",
            is_active=True
        ).on_conflict_do_nothing(index_elements=["connector_id"]).returning(text("id"))
        result = await session.execute(stmt)
        row = result.first()
        if row:
            return type("obj", (object,), {"id": row[0]})()

        result = await session.execute(
            select(text("id")).select_from(text("catalog.connectors")).where(text("connector_id = :cid"), {"cid": connector_id})
        )
        row = result.first()
        return type("obj", (object,), {"id": row[0]})()

    async def _upsert_dataset(self, session, connector_id: int, ds: dict):
        checksum = self._compute_checksum(json.dumps(ds.get("metadata", {}), sort_keys=True))

        stmt = pg_insert(text("catalog.datasets")).values(
            connector_id=connector_id,
            external_id=ds.get("external_id"),
            name=ds.get("name", ds.get("external_id")),
            description=ds.get("description", ""),
            category=ds.get("category", ""),
            subcategory=ds.get("subcategory", ""),
            format=ds.get("format", ""),
            compression=ds.get("compression", ""),
            encoding=ds.get("encoding", "utf-8"),
            schema_definition=ds.get("schema_definition", {}),
            schema_version=ds.get("schema_version", "1.0"),
            period_type=ds.get("period_type", "year"),
            available_periods=ds.get("available_periods", []),
            territorial_level=ds.get("territorial_level", "municipality"),
            territorial_codes=ds.get("territorial_codes", []),
            variables=ds.get("variables", []),
            size_bytes=ds.get("size_bytes", 0),
            checksum_sha256=checksum,
            download_url=ds.get("download_url", ""),
            access_type=ds.get("access_type", "open"),
            license=ds.get("license", ""),
            update_frequency=ds.get("update_frequency", ""),
            last_updated_at=ds.get("last_updated_at"),
            metadata=ds.get("metadata", {})
        ).on_conflict_do_update(
            index_elements=["connector_id", "external_id"],
            set_={
                "name": ds.get("name", ds.get("external_id")),
                "description": ds.get("description", ""),
                "schema_definition": ds.get("schema_definition", {}),
                "schema_version": ds.get("schema_version", "1.0"),
                "available_periods": ds.get("available_periods", []),
                "territorial_codes": ds.get("territorial_codes", []),
                "variables": ds.get("variables", []),
                "size_bytes": ds.get("size_bytes", 0),
                "checksum_sha256": checksum,
                "download_url": ds.get("download_url", ""),
                "last_updated_at": ds.get("last_updated_at"),
                "metadata": ds.get("metadata", {}),
                "updated_at": text("now()")
            }
        ).returning(text("id, created_at, updated_at"))
        result = await session.execute(stmt)
        row = result.first()
        return type("obj", (object,), {"id": row[0], "created_at": row[1], "updated_at": row[2]})()

    async def _upsert_resource(self, session, dataset_id: int, res: dict):
        checksum = self._compute_checksum(json.dumps(res.get("metadata", {}), sort_keys=True))

        stmt = pg_insert(text("catalog.dataset_resources")).values(
            dataset_id=dataset_id,
            resource_id=res.get("resource_id"),
            name=res.get("name", res.get("resource_id")),
            format=res.get("format", ""),
            size_bytes=res.get("size_bytes", 0),
            checksum_sha256=checksum,
            download_url=res.get("download_url", ""),
            path_in_archive=res.get("path_in_archive", ""),
            period=res.get("period", ""),
            variables=res.get("variables", []),
            schema_definition=res.get("schema_definition", {}),
            metadata=res.get("metadata", {})
        ).on_conflict_do_update(
            index_elements=["dataset_id", "resource_id"],
            set_={
                "name": res.get("name", res.get("resource_id")),
                "format": res.get("format", ""),
                "size_bytes": res.get("size_bytes", 0),
                "checksum_sha256": checksum,
                "download_url": res.get("download_url", ""),
                "path_in_archive": res.get("path_in_archive", ""),
                "period": res.get("period", ""),
                "variables": res.get("variables", []),
                "schema_definition": res.get("schema_definition", {}),
                "metadata": res.get("metadata", {}),
            }
        )
        await session.execute(stmt)

    def _compute_checksum(self, data: str) -> str:
        return hashlib.sha256(data.encode()).hexdigest()


class DatasetRegistry:
    @staticmethod
    async def list_datasets(
        connector_id: Optional[str] = None,
        category: Optional[str] = None,
        subcategory: Optional[str] = None,
        is_active: bool = True,
        limit: int = 100,
        offset: int = 0
    ) -> list[dict]:
        async with SessionLocal() as session:
            query = "SELECT * FROM catalog.datasets WHERE is_active = :active"
            params = {"active": is_active}

            if connector_id:
                query += " AND connector_id = (SELECT id FROM catalog.connectors WHERE connector_id = :cid)"
                params["cid"] = connector_id

            if category:
                query += " AND category = :cat"
                params["cat"] = category

            if subcategory:
                query += " AND subcategory = :subcat"
                params["subcat"] = subcategory

            query += " ORDER BY name LIMIT :lim OFFSET :off"
            params["lim"] = limit
            params["off"] = offset

            result = await session.execute(text(query), params)
            return [dict(row._mapping) for row in result]

    @staticmethod
    async def get_dataset(dataset_id: int) -> Optional[dict]:
        async with SessionLocal() as session:
            result = await session.execute(text("SELECT * FROM catalog.datasets WHERE id = :id"), {"id": dataset_id})
            row = result.first()
            return dict(row._mapping) if row else None

    @staticmethod
    async def get_resources(dataset_id: int) -> list[dict]:
        async with SessionLocal() as session:
            result = await session.execute(
                text("SELECT * FROM catalog.dataset_resources WHERE dataset_id = :id AND is_active = true"),
                {"id": dataset_id}
            )
            return [dict(row._mapping) for row in result]

    @staticmethod
    async def search_datasets(query: str, limit: int = 20) -> list[dict]:
        async with SessionLocal() as session:
            result = await session.execute(text("""
                SELECT * FROM catalog.datasets
                WHERE is_active = true
                AND (name ILIKE :q OR description ILIKE :q OR external_id ILIKE :q)
                ORDER BY name LIMIT :lim
            """), {"q": f"%{query}%", "lim": limit})
            return [dict(row._mapping) for row in result]


discovery_engine = DatasetDiscoveryEngine()
dataset_registry = DatasetRegistry()