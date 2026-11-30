from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from typing import Optional, List

from ..dependencies import get_db
from ...analytics.aggregations import get_latest_periods

router = APIRouter()


@router.get("/indicators")
async def list_indicators(db: AsyncSession = Depends(get_db)):
    res = await db.execute(
        text("SELECT code, unit, frequency FROM catalog.indicator_definitions ORDER BY code")
    )
    return [dict(r._mapping) for r in res]


@router.get("/indicators/{code}/observations")
async def indicator_observations(code: str, db: AsyncSession = Depends(get_db)):
    res = await db.execute(
        text("SELECT * FROM silver.observations WHERE indicator_code=:c ORDER BY reference_period"),
        {"c": code},
    )
    return [dict(r._mapping) for r in res]


@router.get("/indicators/{code}/history")
async def indicator_history(
    code: str,
    territory: Optional[str] = Query(None, description="Municipality code"),
    limit: int = Query(100, ge=1, le=1000),
    db: AsyncSession = Depends(get_db),
):
    q = """SELECT o.*, i.code as indicator_code, i.unit, i.frequency
           FROM silver.observations o
           JOIN catalog.indicator_definitions i ON i.code = o.indicator_code
           WHERE o.indicator_code = :code"""
    params = {"code": code}
    if territory:
        q += " AND o.territory_code = :territory"
        params["territory"] = territory
    q += " ORDER BY o.reference_period DESC LIMIT :limit"
    params["limit"] = limit
    res = await db.execute(text(q), params)
    return [dict(r._mapping) for r in res]


@router.get("/indicators/{code}/metadata")
async def indicator_metadata(code: str, db: AsyncSession = Depends(get_db)):
    res = await db.execute(
        text("SELECT * FROM catalog.indicator_definitions WHERE code = :c"),
        {"c": code},
    )
    row = res.first()
    if not row:
        raise HTTPException(404, "not found")
    return dict(row._mapping)


@router.get("/indicators/{code}/derived")
async def indicator_derived(
    code: str,
    territory: Optional[str] = Query(None, description="Municipality code"),
    db: AsyncSession = Depends(get_db),
):
    q = """SELECT * FROM gold.derived_indicators WHERE indicator_code = :code"""
    params = {"code": code}
    if territory:
        q += " AND territory_code = :territory"
        params["territory"] = territory
    q += " ORDER BY reference_period DESC"
    res = await db.execute(text(q), params)
    return [dict(r._mapping) for r in res]
