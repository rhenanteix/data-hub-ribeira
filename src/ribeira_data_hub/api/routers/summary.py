from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..dependencies import get_db

router = APIRouter()


@router.get("/municipalities/{code}/summary")
async def municipality_summary(code: str, db: AsyncSession = Depends(get_db)):
    terr = await db.execute(text("SELECT * FROM silver.territories WHERE code=:c"), {"c": code})
    t = terr.first()
    if not t:
        raise HTTPException(404, "not found")
    obs = await db.execute(
        text("SELECT * FROM silver.observations WHERE territory_code=:c ORDER BY reference_period"),
        {"c": code},
    )
    return {"territory": dict(t._mapping), "observations": [dict(r._mapping) for r in obs]}


@router.get("/municipalities/{code}/tourism/summary")
async def tourism_summary(code: str, db: AsyncSession = Depends(get_db)):
    return {"territory_code": code, "providers": []}


@router.get("/municipalities/{code}/economy/summary")
async def economy_summary(code: str, db: AsyncSession = Depends(get_db)):
    return {"territory_code": code, "gdp": None}


@router.get("/municipalities/{code}/demography/summary")
async def demography_summary(code: str, db: AsyncSession = Depends(get_db)):
    return {"territory_code": code, "population": None}
