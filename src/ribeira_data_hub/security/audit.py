import json
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..core.database import SessionLocal


@dataclass
class AuditEvent:
    event_type: str
    event_category: str
    actor_type: str
    actor_id: str | None
    actor_name: str | None
    resource_type: str | None
    resource_id: str | None
    action: str
    outcome: str
    details: dict[str, Any]
    ip_address: str | None
    user_agent: str | None
    correlation_id: str | None


async def log_audit_event(event: AuditEvent) -> int:
    correlation_id = event.correlation_id or str(uuid.uuid4())

    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                INSERT INTO governance.audit_log
                (event_type, event_category, actor_type, actor_id, actor_name,
                 resource_type, resource_id, action, outcome, details,
                 ip_address, user_agent, correlation_id)
                VALUES (:event_type, :event_category, :actor_type, :actor_id, :actor_name,
                        :resource_type, :resource_id, :action, :outcome, :details,
                        :ip_address, :user_agent, :correlation_id)
                RETURNING id
            """),
            {
                "event_type": event.event_type,
                "event_category": event.event_category,
                "actor_type": event.actor_type,
                "actor_id": event.actor_id,
                "actor_name": event.actor_name,
                "resource_type": event.resource_type,
                "resource_id": event.resource_id,
                "action": event.action,
                "outcome": event.outcome,
                "details": json.dumps(event.details),
                "ip_address": event.ip_address,
                "user_agent": event.user_agent,
                "correlation_id": correlation_id,
            },
        )
        await session.commit()
        return result.scalar()


async def log_api_access(
    endpoint: str,
    method: str,
    status_code: int,
    response_time_ms: int,
    actor_type: str,
    actor_id: str,
    actor_name: str | None,
    ip_address: str | None,
    user_agent: str | None,
    correlation_id: str | None = None,
) -> int:
    return await log_audit_event(AuditEvent(
        event_type="api_access",
        event_category="api",
        actor_type=actor_type,
        actor_id=actor_id,
        actor_name=actor_name,
        resource_type="endpoint",
        resource_id=endpoint,
        action=method,
        outcome="success" if 200 <= status_code < 400 else "failure",
        details={"status_code": status_code, "response_time_ms": response_time_ms},
        ip_address=ip_address,
        user_agent=user_agent,
        correlation_id=correlation_id,
    ))


async def log_data_access(
    dataset_code: str,
    layer: str,
    territory_codes: list[str],
    action: str,
    outcome: str,
    actor_type: str,
    actor_id: str,
    actor_name: str | None,
    details: dict[str, Any] | None = None,
    ip_address: str | None = None,
    user_agent: str | None = None,
    correlation_id: str | None = None,
) -> int:
    return await log_audit_event(AuditEvent(
        event_type="data_access",
        event_category="data",
        actor_type=actor_type,
        actor_id=actor_id,
        actor_name=actor_name,
        resource_type="dataset",
        resource_id=dataset_code,
        action=action,
        outcome=outcome,
        details={"layer": layer, "territories": territory_codes, **(details or {})},
        ip_address=ip_address,
        user_agent=user_agent,
        correlation_id=correlation_id,
    ))


async def log_pipeline_event(
    pipeline_code: str,
    pipeline_run_id: int,
    action: str,
    outcome: str,
    actor_type: str,
    actor_id: str,
    actor_name: str | None,
    details: dict[str, Any] | None = None,
    ip_address: str | None = None,
    user_agent: str | None = None,
    correlation_id: str | None = None,
) -> int:
    return await log_audit_event(AuditEvent(
        event_type="pipeline_execution",
        event_category="pipeline",
        actor_type=actor_type,
        actor_id=actor_id,
        actor_name=actor_name,
        resource_type="pipeline",
        resource_id=pipeline_code,
        action=action,
        outcome=outcome,
        details={"pipeline_run_id": pipeline_run_id, **(details or {})},
        ip_address=ip_address,
        user_agent=user_agent,
        correlation_id=correlation_id,
    ))


async def log_security_event(
    event_type: str,
    action: str,
    outcome: str,
    actor_type: str,
    actor_id: str,
    actor_name: str | None,
    details: dict[str, Any] | None = None,
    ip_address: str | None = None,
    user_agent: str | None = None,
    correlation_id: str | None = None,
) -> int:
    return await log_audit_event(AuditEvent(
        event_type=event_type,
        event_category="security",
        actor_type=actor_type,
        actor_id=actor_id,
        actor_name=actor_name,
        resource_type="security",
        resource_id=event_type,
        action=action,
        outcome=outcome,
        details=details or {},
        ip_address=ip_address,
        user_agent=user_agent,
        correlation_id=correlation_id,
    ))


async def query_audit_log(
    event_type: str | None = None,
    event_category: str | None = None,
    actor_type: str | None = None,
    actor_id: str | None = None,
    resource_type: str | None = None,
    resource_id: str | None = None,
    start_date: datetime | None = None,
    end_date: datetime | None = None,
    limit: int = 100,
    offset: int = 0,
) -> list[dict[str, Any]]:
    conditions = []
    params = {"limit": limit, "offset": offset}

    if event_type:
        conditions.append("event_type = :event_type")
        params["event_type"] = event_type
    if event_category:
        conditions.append("event_category = :event_category")
        params["event_category"] = event_category
    if actor_type:
        conditions.append("actor_type = :actor_type")
        params["actor_type"] = actor_type
    if actor_id:
        conditions.append("actor_id = :actor_id")
        params["actor_id"] = actor_id
    if resource_type:
        conditions.append("resource_type = :resource_type")
        params["resource_type"] = resource_type
    if resource_id:
        conditions.append("resource_id = :resource_id")
        params["resource_id"] = resource_id
    if start_date:
        conditions.append("created_at >= :start_date")
        params["start_date"] = start_date
    if end_date:
        conditions.append("created_at <= :end_date")
        params["end_date"] = end_date

    where_clause = "WHERE " + " AND ".join(conditions) if conditions else ""

    async with SessionLocal() as session:
        result = await session.execute(
            text(f"""
                SELECT * FROM governance.audit_log
                {where_clause}
                ORDER BY created_at DESC
                LIMIT :limit OFFSET :offset
            """),
            params,
        )
        return [dict(row._mapping) for row in result]