from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..dependencies import get_db

router = APIRouter()


class MunicipalityOut(BaseModel):
    code: str
    name: str
    uf: str
    level: str


@router.get("/municipalities", response_model=list[MunicipalityOut])
async def list_municipalities(
    uf: str | None = None, name: str | None = None, db: AsyncSession = Depends(get_db)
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
    indicator: str | None = None,
    period: str | None = None,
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
