import io
import json
import orjson
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.csv as csv
from datetime import datetime, timedelta
from dataclasses import dataclass
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..core.database import SessionLocal
from ..storage.service import get_storage_service
from .query_engine import SQLQueryEngine


@dataclass
class ExportResult:
    export_id: int
    storage_key: str
    file_size_bytes: int
    row_count: int
    format: str


async def create_export(
    name: str,
    description: str,
    query_id: int | None = None,
    format: str = "parquet",
    compression: str = "snappy",
    filter_params: dict[str, Any] | None = None,
    territory_codes: list[str] | None = None,
    indicator_codes: list[str] | None = None,
    period_start: str | None = None,
    period_end: str | None = None,
    requested_by_type: str = "user",
    requested_by_id: str = "system",
    expires_in_days: int = 7,
) -> int:
    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                INSERT INTO access.exports
                (name, description, query_id, format, compression, filter_params,
                 territory_codes, indicator_codes, period_start, period_end,
                 requested_by_type, requested_by_id, expires_at)
                VALUES (:name, :description, :query_id, :format, :compression, :filter_params,
                        :territory_codes, :indicator_codes, :period_start, :period_end,
                        :requested_by_type, :requested_by_id, :expires_at)
                RETURNING id
            """),
            {
                "name": name,
                "description": description,
                "query_id": query_id,
                "format": format,
                "compression": compression,
                "filter_params": orjson.dumps(filter_params or {}).decode(),
                "territory_codes": orjson.dumps(territory_codes or []).decode(),
                "indicator_codes": orjson.dumps(indicator_codes or []).decode(),
                "period_start": period_start,
                "period_end": period_end,
                "requested_by_type": requested_by_type,
                "requested_by_id": requested_by_id,
                "expires_at": datetime.utcnow() + timedelta(days=expires_in_days),
            },
        )
        await session.commit()
        return result.scalar()


async def generate_export(export_id: int) -> ExportResult:
    storage = get_storage_service()
    engine = SQLQueryEngine(max_rows=1000000)

    async with SessionLocal() as session:
        export = await session.execute(
            text("SELECT * FROM access.exports WHERE id = :id"),
            {"id": export_id},
        )
        export_row = export.first()
        if not export_row:
            raise ValueError(f"Export not found: {export_id}")

        if export_row.status != "pending":
            raise ValueError(f"Export {export_id} is not in pending status")

        await session.execute(
            text("UPDATE access.exports SET status = 'generating' WHERE id = :id"),
            {"id": export_id},
        )
        await session.commit()

    try:
        sql_query = ""
        parameters = {}

        if export_row.query_id:
            from .query_engine import get_saved_query
            saved_query = await get_saved_query(export_row.query_id)
            if not saved_query:
                raise ValueError(f"Saved query not found: {export_row.query_id}")
            sql_query = saved_query["sql_query"]
            parameters = saved_query["parameters"] or {}

        filter_params = export_row.filter_params or {}
        if filter_params:
            filter_params = orjson.loads(filter_params) if isinstance(filter_params, str) else filter_params

        where_clauses = []
        if filter_params:
            for key, value in filter_params.items():
                where_clauses.append(f"{key} = :{key}")
                parameters[key] = value

        territory_codes = export_row.territory_codes or []
        if territory_codes:
            territory_codes = orjson.loads(territory_codes) if isinstance(territory_codes, str) else territory_codes
            if territory_codes:
                placeholders = ",".join([f":territory_{i}" for i in range(len(territory_codes))])
                where_clauses.append(f"territory_code IN ({placeholders})")
                for i, code in enumerate(territory_codes):
                    parameters[f"territory_{i}"] = code

        indicator_codes = export_row.indicator_codes or []
        if indicator_codes:
            indicator_codes = orjson.loads(indicator_codes) if isinstance(indicator_codes, str) else indicator_codes
            if indicator_codes:
                placeholders = ",".join([f":indicator_{i}" for i in range(len(indicator_codes))])
                where_clauses.append(f"indicator_code IN ({placeholders})")
                for i, code in enumerate(indicator_codes):
                    parameters[f"indicator_{i}"] = code

        if export_row.period_start:
            where_clauses.append("reference_period >= :period_start")
            parameters["period_start"] = export_row.period_start
        if export_row.period_end:
            where_clauses.append("reference_period <= :period_end")
            parameters["period_end"] = export_row.period_end

        where_clause = ""
        if where_clauses:
            where_clause = "WHERE " + " AND ".join(where_clauses)

        final_query = f"{sql_query} {where_clause}"

        result = await engine.execute(
            sql=final_query,
            parameters=parameters,
            actor_type="system",
            actor_id="export",
        )

        timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        filename = f"export_{export_id}_{timestamp}.{export_row.format}"
        object_key = f"exports/{filename}"

        file_size = 0
        if export_row.format == "parquet":
            table = pa.Table.from_pylist(result.rows)
            buffer = io.BytesIO()
            pq.write_table(table, buffer, compression=export_row.compression)
            buffer.seek(0)
            await storage.put_object(
                key=object_key,
                data=buffer.read(),
                content_type="application/octet-stream",
            )
            file_size = buffer.tell()

        elif export_row.format == "csv":
            if result.rows:
                table = pa.Table.from_pylist(result.rows)
                buffer = io.BytesIO()
                csv.write_csv(table, buffer)
                buffer.seek(0)
                await storage.put_object(
                    key=object_key,
                    data=buffer.read(),
                    content_type="text/csv",
                )
                file_size = buffer.tell()
            else:
                await storage.put_object(
                    key=object_key,
                    data=b"",
                    content_type="text/csv",
                )

        elif export_row.format == "geojson":
            features = []
            for row in result.rows:
                geom = row.pop("geometry", None)
                if geom and isinstance(geom, str):
                    import json
                    geom = json.loads(geom)
                feature = {
                    "type": "Feature",
                    "geometry": geom,
                    "properties": row,
                }
                features.append(feature)
            geojson = {
                "type": "FeatureCollection",
                "features": features,
            }
            data = orjson.dumps(geojson)
            await storage.put_object(
                key=object_key,
                data=data,
                content_type="application/geo+json",
            )
            file_size = len(data)

        elif export_row.format == "json":
            data = orjson.dumps(result.rows)
            await storage.put_object(
                key=object_key,
                data=data,
                content_type="application/json",
            )
            file_size = len(data)

        async with SessionLocal() as session:
            await session.execute(
                text("""
                    UPDATE access.exports
                    SET status = 'completed', storage_object_key = :key, file_size_bytes = :size,
                        row_count = :rows, completed_at = now()
                    WHERE id = :id
                """),
                {"key": object_key, "size": file_size, "rows": result.row_count, "id": export_id},
            )
            await session.commit()

        return ExportResult(
            export_id=export_id,
            storage_key=object_key,
            file_size_bytes=file_size,
            row_count=result.row_count,
            format=export_row.format,
        )

    except Exception as e:
        async with SessionLocal() as session:
            await session.execute(
                text("UPDATE access.exports SET status = 'failed' WHERE id = :id"),
                {"id": export_id},
            )
            await session.commit()
        raise


async def list_exports(
    requested_by_type: str | None = None,
    requested_by_id: str | None = None,
    status: str | None = None,
    limit: int = 50,
    offset: int = 0,
) -> list[dict[str, Any]]:
    conditions = []
    params = {"limit": limit, "offset": offset}

    if requested_by_type:
        conditions.append("requested_by_type = :rbt")
        params["rbt"] = requested_by_type
    if requested_by_id:
        conditions.append("requested_by_id = :rbi")
        params["rbi"] = requested_by_id
    if status:
        conditions.append("status = :status")
        params["status"] = status

    where_clause = "WHERE " + " AND ".join(conditions) if conditions else ""

    async with SessionLocal() as session:
        result = await session.execute(
            text(f"""
                SELECT * FROM access.exports
                {where_clause}
                ORDER BY created_at DESC
                LIMIT :limit OFFSET :offset
            """),
            params,
        )
        return [dict(row._mapping) for row in result]


async def get_export(export_id: int) -> dict[str, Any] | None:
    async with SessionLocal() as session:
        result = await session.execute(
            text("SELECT * FROM access.exports WHERE id = :id"),
            {"id": export_id},
        )
        row = result.first()
        return dict(row._mapping) if row else None