from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from typing import Optional, List

from ..dependencies import get_db
from ...analytics.comparisons import compare_municipalities, get_comparison_metadata

router = APIRouter()


class MunicipalityOut(BaseModel):
    code: str
    name: str
    uf: str
    level: str


@router.get("/municipalities", response_model=List[MunicipalityOut])
async def list_municipalities(
    uf: Optional[str] = None,
    name: Optional[str] = None,
    db: AsyncSession = Depends(get_db),
):
    q = "SELECT code, name, uf, level FROM silver.territories WHERE 1=1"
    params = {}
    if uf:
        q += " AND uf = :uf"
        params["uf"] = uf
    if name:
        q += " AND name ILIKE :name"
        params["name"] = f"%{name}%"
    q += " ORDER BY code"
    res = await db.execute(text(q), params)
    return [dict(r._mapping) for r in res]


@router.get("/municipalities/{code}", response_model=MunicipalityOut)
async def get_municipality(code: str, db: AsyncSession = Depends(get_db)):
    res = await db.execute(
        text("SELECT code, name, uf, level FROM silver.territories WHERE code=:c"), {"c": code}
    )
    row = res.first()
    if not row:
        raise HTTPException(404, "not found")
    return dict(row._mapping)


@router.get("/municipalities/{code}/indicators")
async def municipality_indicators(
    code: str,
    indicator: Optional[str] = None,
    period: Optional[str] = None,
    db: AsyncSession = Depends(get_db),
):
    q = """SELECT o.*, i.code as indicator_code FROM silver.observations o
           JOIN catalog.indicator_definitions i ON i.code=o.indicator_code
           WHERE o.territory_code=:c"""
    params = {"c": code}
    if indicator:
        q += " AND o.indicator_code=:ind"
        params["ind"] = indicator
    if period:
        q += " AND o.reference_period=:p"
        params["p"] = period
    q += " ORDER BY o.reference_period"
    res = await db.execute(text(q), params)
    return [dict(r._mapping) for r in res]


@router.get("/municipalities/compare")
async def compare_municipalities_endpoint(
    municipalities: str = Query(..., description="Comma-separated municipality codes"),
    indicators: Optional[str] = Query(None, description="Comma-separated indicator codes"),
    period: Optional[str] = Query(None, description="Reference period (YYYY)"),
    period_policy: str = Query("latest_common", description="Period selection policy"),
):
    municipality_codes = municipalities.split(",")
    indicator_list = indicators.split(",") if indicators else None

    result = await compare_municipalities(
        municipality_codes=municipality_codes,
        indicators=indicator_list,
        period=period,
        period_policy=period_policy,
    )

    if "error" in result:
        raise HTTPException(400, result["error"])

    return result


@router.get("/municipalities/compare/metadata")
async def compare_metadata(
    municipalities: str = Query(..., description="Comma-separated municipality codes"),
):
    municipality_codes = municipalities.split(",")
    result = await get_comparison_metadata(municipality_codes)
    return result
