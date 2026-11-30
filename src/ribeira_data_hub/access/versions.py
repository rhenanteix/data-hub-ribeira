import json
from datetime import datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..core.database import SessionLocal


async def register_api_version(
    version: str,
    title: str,
    description: str = "",
    openapi_spec: dict[str, Any] | None = None,
    deprecated: bool = False,
    sunset_date: str | None = None,
) -> int:
    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                INSERT INTO access.api_versions
                (version, title, description, openapi_spec, deprecated, sunset_date)
                VALUES (:version, :title, :description, :spec, :deprecated, :sunset)
                ON CONFLICT (version) DO UPDATE SET
                    title = EXCLUDED.title,
                    description = EXCLUDED.description,
                    openapi_spec = EXCLUDED.openapi_spec,
                    deprecated = EXCLUDED.deprecated,
                    sunset_date = EXCLUDED.sunset_date
                RETURNING id
            """),
            {
                "version": version,
                "title": title,
                "description": description,
                "spec": json.dumps(openapi_spec) if openapi_spec else None,
                "deprecated": deprecated,
                "sunset": sunset_date,
            },
        )
        await session.commit()
        return result.scalar()


async def list_api_versions(
    deprecated: bool | None = None,
) -> list[dict[str, Any]]:
    conditions = []
    params = {}

    if deprecated is not None:
        conditions.append("deprecated = :deprecated")
        params["deprecated"] = deprecated

    where_clause = "WHERE " + " AND ".join(conditions) if conditions else ""

    async with SessionLocal() as session:
        result = await session.execute(
            text(f"""
                SELECT * FROM access.api_versions
                {where_clause}
                ORDER BY released_at DESC
            """),
            params,
        )
        return [dict(row._mapping) for row in result]


async def get_api_version(version: str) -> dict[str, Any] | None:
    async with SessionLocal() as session:
        result = await session.execute(
            text("SELECT * FROM access.api_versions WHERE version = :version"),
            {"version": version},
        )
        row = result.first()
        return dict(row._mapping) if row else None


async def deprecate_api_version(version: str, sunset_date: str | None = None) -> bool:
    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                UPDATE access.api_versions
                SET deprecated = true, sunset_date = :sunset
                WHERE version = :version
            """),
            {"version": version, "sunset": sunset_date},
        )
        await session.commit()
        return result.rowcount > 0


async def generate_openapi_for_version(
    app,
    version: str,
    title: str = "Ribeira Data Hub API",
    description: str = "Territorial data infrastructure platform",
) -> dict[str, Any]:
    from fastapi.openapi.utils import get_openapi

    return get_openapi(
        title=title,
        version=version,
        description=description,
        routes=app.routes,
    )