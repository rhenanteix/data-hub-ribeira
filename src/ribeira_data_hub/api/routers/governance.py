from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..dependencies import get_current_user, get_db, require_scopes
from ...governance.lineage import (
    get_upstream_lineage,
    get_downstream_lineage,
    get_full_lineage_graph,
    LineageEdge,
)
from ...security.audit import query_audit_log
from ...security.auth import User, APIKey

router = APIRouter(prefix="/governance", tags=["governance"])


class LineageEdgeResponse(BaseModel):
    source_type: str
    source_id: str
    target_type: str
    target_id: str
    relationship_type: str
    transformation_description: str | None
    pipeline_code: str | None
    pipeline_run_id: int | None
    metadata: dict


class LineageGraphResponse(BaseModel):
    center: str
    nodes: list[dict]
    edges: list[dict]


@router.get("/audit-log")
async def get_audit_log(
    event_type: str | None = Query(None),
    event_category: str | None = Query(None),
    actor_type: str | None = Query(None),
    actor_id: str | None = Query(None),
    resource_type: str | None = Query(None),
    resource_id: str | None = Query(None),
    start_date: datetime | None = Query(None),
    end_date: datetime | None = Query(None),
    limit: int = Query(100, le=1000),
    offset: int = Query(0, ge=0),
    current: User | APIKey = Depends(require_scopes("admin", "audit:read")),
):
    results = await query_audit_log(
        event_type=event_type,
        event_category=event_category,
        actor_type=actor_type,
        actor_id=actor_id,
        resource_type=resource_type,
        resource_id=resource_id,
        start_date=start_date,
        end_date=end_date,
        limit=limit,
        offset=offset,
    )
    return results


@router.get("/lineage/upstream")
async def get_upstream_lineage_endpoint(
    target_type: str = Query(...),
    target_id: str = Query(...),
    max_depth: int = Query(5, le=10),
    current: User | APIKey = Depends(require_scopes("admin", "lineage:read")),
):
    edges = await get_upstream_lineage(target_type, target_id, max_depth)
    return [LineageEdgeResponse(**edge.__dict__) for edge in edges]


@router.get("/lineage/downstream")
async def get_downstream_lineage_endpoint(
    source_type: str = Query(...),
    source_id: str = Query(...),
    max_depth: int = Query(5, le=10),
    current: User | APIKey = Depends(require_scopes("admin", "lineage:read")),
):
    edges = await get_downstream_lineage(source_type, source_id, max_depth)
    return [LineageEdgeResponse(**edge.__dict__) for edge in edges]


@router.get("/lineage/graph", response_model=LineageGraphResponse)
async def get_lineage_graph(
    node_type: str = Query(...),
    node_id: str = Query(...),
    max_depth: int = Query(5, le=10),
    current: User | APIKey = Depends(require_scopes("admin", "lineage:read")),
):
    graph = await get_full_lineage_graph(node_type, node_id, max_depth)
    return LineageGraphResponse(**graph)


@router.get("/policies")
async def list_data_policies(
    dataset_code: str | None = Query(None),
    policy_type: str | None = Query(None),
    current: User | APIKey = Depends(require_scopes("admin", "policies:read")),
):
    from ...core.database import SessionLocal

    conditions = []
    params = {}

    if dataset_code:
        conditions.append("dataset_code = :dataset")
        params["dataset"] = dataset_code
    if policy_type:
        conditions.append("policy_type = :policy_type")
        params["policy_type"] = policy_type

    where_clause = "WHERE " + " AND ".join(conditions) if conditions else ""

    async with SessionLocal() as session:
        result = await session.execute(
            text(f"""
                SELECT * FROM governance.data_catalog_policies
                {where_clause}
                ORDER BY dataset_code, policy_type
            """),
            params,
        )
        return [dict(row._mapping) for row in result]


@router.post("/policies")
async def create_data_policy(
    dataset_code: str,
    policy_type: str,
    policy_config: dict,
    applies_to_roles: list[str] | None = None,
    applies_to_scopes: list[str] | None = None,
    current: User | APIKey = Depends(require_scopes("admin", "policies:write")),
):
    from ...core.database import SessionLocal
    import json

    async with SessionLocal() as session:
        await session.execute(
            text("""
                INSERT INTO governance.data_catalog_policies
                (dataset_code, policy_type, policy_config, applies_to_roles, applies_to_scopes)
                VALUES (:dataset, :policy_type, :config, :roles, :scopes)
                ON CONFLICT (dataset_code, policy_type) DO UPDATE SET
                    policy_config = EXCLUDED.policy_config,
                    applies_to_roles = EXCLUDED.applies_to_roles,
                    applies_to_scopes = EXCLUDED.applies_to_scopes,
                    updated_at = now()
            """),
            {
                "dataset": dataset_code,
                "policy_type": policy_type,
                "config": json.dumps(policy_config),
                "roles": json.dumps(applies_to_roles or []),
                "scopes": json.dumps(applies_to_scopes or []),
            },
        )
        await session.commit()
    return {"message": "Policy created/updated"}