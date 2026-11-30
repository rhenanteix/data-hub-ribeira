from fastapi import APIRouter, Depends
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..dependencies import get_db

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
