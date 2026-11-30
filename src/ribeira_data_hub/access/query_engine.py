import json
import re
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import orjson
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..core.database import SessionLocal
from ..security.audit import log_audit_event, AuditEvent


@dataclass
class QueryResult:
    columns: list[str]
    rows: list[dict[str, Any]]
    row_count: int
    execution_time_ms: int


class SQLQueryEngine:
    PARAM_PATTERN = re.compile(r":(\w+)")

    def __init__(self, max_rows: int = 10000, timeout_seconds: int = 30):
        self.max_rows = max_rows
        self.timeout_seconds = timeout_seconds

    def _extract_parameters(self, sql: str) -> list[str]:
        return list(set(self.PARAM_PATTERN.findall(sql)))

    def _validate_sql(self, sql: str) -> tuple[bool, str | None]:
        sql_upper = sql.strip().upper()

        if not sql_upper.startswith(("SELECT", "WITH")):
            return False, "Only SELECT and WITH queries are allowed"

        forbidden = [
            "INSERT", "UPDATE", "DELETE", "DROP", "CREATE", "ALTER",
            "TRUNCATE", "GRANT", "REVOKE", "COMMIT", "ROLLBACK",
            "COPY", "VACUUM", "ANALYZE", "REINDEX", "CLUSTER",
        ]
        for word in forbidden:
            if re.search(rf"\b{word}\b", sql_upper):
                return False, f"Forbidden keyword: {word}"

        if "--" in sql or "/*" in sql:
            return False, "Comments not allowed in queries"

        return True, None

    async def execute(
        self,
        sql: str,
        parameters: dict[str, Any] | None = None,
        actor_type: str = "system",
        actor_id: str = "system",
        actor_name: str | None = None,
        saved_query_id: int | None = None,
    ) -> QueryResult:
        valid, error = self._validate_sql(sql)
        if not valid:
            raise ValueError(f"Invalid SQL: {error}")

        params = parameters or {}
        missing_params = set(self._extract_parameters(sql)) - set(params.keys())
        if missing_params:
            raise ValueError(f"Missing parameters: {missing_params}")

        start_time = datetime.utcnow()

        async with SessionLocal() as session:
            await session.execute(text(f"SET LOCAL statement_timeout = {self.timeout_seconds * 1000}"))

            try:
                result = await session.execute(text(sql), params)
                rows = [dict(row._mapping) for row in result.fetchmany(self.max_rows)]
                columns = list(result.keys()) if result.keys() else []

                execution_time_ms = int((datetime.utcnow() - start_time).total_seconds() * 1000)

                await log_audit_event(AuditEvent(
                    event_type="query_execution",
                    event_category="access",
                    actor_type="system",
                    actor_id=actor_id,
                    actor_name=actor_name,
                    resource_type="saved_query" if saved_query_id else "ad_hoc_query",
                    resource_id=str(saved_query_id) if saved_query_id else "ad_hoc",
                    action="execute",
                    outcome="success",
                    details={
                        "row_count": len(rows),
                        "execution_time_ms": execution_time_ms,
                        "parameters": params,
                    },
                    ip_address=None,
                    user_agent=None,
                    correlation_id=None,
                ))

                return QueryResult(
                    columns=columns,
                    rows=rows,
                    row_count=len(rows),
                    execution_time_ms=execution_time_ms,
                )

            except Exception as e:
                execution_time_ms = int((datetime.utcnow() - start_time).total_seconds() * 1000)

                await log_audit_event(AuditEvent(
                    event_type="query_execution",
                    event_category="access",
                    actor_type="system",
                    actor_id=actor_id,
                    actor_name=actor_name,
                    resource_type="saved_query" if saved_query_id else "ad_hoc_query",
                    resource_id=str(saved_query_id) if saved_query_id else "ad_hoc",
                    action="execute",
                    outcome="failure",
                    details={
                        "error": str(e),
                        "execution_time_ms": execution_time_ms,
                        "parameters": params,
                    },
                    ip_address=None,
                    user_agent=None,
                    correlation_id=None,
                ))
                raise


async def get_saved_query(query_id: int) -> dict[str, Any] | None:
    async with SessionLocal() as session:
        result = await session.execute(
            text("SELECT * FROM access.saved_queries WHERE id = :id"),
            {"id": query_id},
        )
        row = result.first()
        return dict(row._mapping) if row else None


async def list_saved_queries(
    owner_type: str | None = None,
    owner_id: str | None = None,
    is_public: bool | None = None,
    limit: int = 50,
    offset: int = 0,
) -> list[dict[str, Any]]:
    conditions = []
    params = {"limit": limit, "offset": offset}

    if owner_type:
        conditions.append("owner_type = :owner_type")
        params["owner_type"] = owner_type
    if owner_id:
        conditions.append("owner_id = :owner_id")
        params["owner_id"] = owner_id
    if is_public is not None:
        conditions.append("is_public = :is_public")
        params["is_public"] = is_public

    where_clause = "WHERE " + " AND ".join(conditions) if conditions else ""

    async with SessionLocal() as session:
        result = await session.execute(
            text(f"""
                SELECT * FROM access.saved_queries
                {where_clause}
                ORDER BY updated_at DESC
                LIMIT :limit OFFSET :offset
            """),
            params,
        )
        return [dict(row._mapping) for row in result]


async def create_saved_query(
    name: str,
    sql_query: str,
    description: str = "",
    parameters: dict[str, Any] | None = None,
    tags: list[str] | None = None,
    is_public: bool = False,
    owner_type: str = "user",
    owner_id: str = "system",
) -> int:
    from ..core.config import settings

    engine = SQLQueryEngine()
    engine._validate_sql(sql_query)

    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                INSERT INTO access.saved_queries
                (name, description, sql_query, parameters, tags, is_public, owner_type, owner_id)
                VALUES (:name, :description, :sql, :parameters, :tags, :is_public, :owner_type, :owner_id)
                RETURNING id
            """),
            {
                "name": name,
                "description": description,
                "sql": sql_query,
                "parameters": orjson.dumps(parameters or {}).decode(),
                "tags": orjson.dumps(tags or []).decode(),
                "is_public": is_public,
                "owner_type": owner_type,
                "owner_id": owner_id,
            },
        )
        await session.commit()
        return result.scalar()


async def record_query_execution(
    saved_query_id: int | None,
    sql_query: str,
    parameters: dict[str, Any],
    actor_type: str,
    actor_id: str,
    actor_name: str | None,
    status: str,
    row_count: int = 0,
    bytes_returned: int = 0,
    execution_time_ms: int = 0,
    error_message: str | None = None,
) -> int:
    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                INSERT INTO access.query_executions
                (saved_query_id, sql_query, parameters, actor_type, actor_id, actor_name,
                 status, row_count, bytes_returned, execution_time_ms, error_message)
                VALUES (:sqid, :sql, :params, :actor_type, :actor_id, :actor_name,
                        :status, :row_count, :bytes, :time_ms, :error)
                RETURNING id
            """),
            {
                "sqid": saved_query_id,
                "sql": sql_query,
                "params": orjson.dumps(parameters).decode(),
                "actor_type": actor_type,
                "actor_id": actor_id,
                "actor_name": actor_name,
                "status": status,
                "row_count": row_count,
                "bytes": bytes_returned,
                "time_ms": execution_time_ms,
                "error": error_message,
            },
        )
        await session.commit()
        return result.scalar()