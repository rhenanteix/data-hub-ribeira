from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from typing import Optional

from ..dependencies import get_db
from ...analytics.aggregations import get_latest_periods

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
    providers = await db.execute(
        text("SELECT * FROM silver.tourism_providers WHERE municipality_code=:c"),
        {"c": code},
    )
    return {"territory_code": code, "providers": [dict(r._mapping) for r in providers]}


@router.get("/municipalities/{code}/economy/summary")
async def economy_summary(code: str, db: AsyncSession = Depends(get_db)):
    gdp = await db.execute(
        text("""
            SELECT o.*, i.code as indicator_code, i.unit
            FROM silver.observations o
            JOIN catalog.indicator_definitions i ON i.code = o.indicator_code
            WHERE o.territory_code = :c AND i.code LIKE '%gdp%'
            ORDER BY o.reference_period
        """),
        {"c": code},
    )
    return {"territory_code": code, "gdp": [dict(r._mapping) for r in gdp]}


@router.get("/municipalities/{code}/demography/summary")
async def demography_summary(code: str, db: AsyncSession = Depends(get_db)):
    pop = await db.execute(
        text("""
            SELECT o.*, i.code as indicator_code, i.unit
            FROM silver.observations o
            JOIN catalog.indicator_definitions i ON i.code = o.indicator_code
            WHERE o.territory_code = :c AND i.code IN ('population_estimate', 'census_population', 'population_density')
            ORDER BY o.reference_period
        """),
        {"c": code},
    )
    return {"territory_code": code, "demography": [dict(r._mapping) for r in pop]}


@router.get("/municipalities/{code}/derived-indicators")
async def municipality_derived_indicators(
    code: str,
    db: AsyncSession = Depends(get_db),
):
    derived = await db.execute(
        text("SELECT * FROM gold.derived_indicators WHERE territory_code = :c ORDER BY indicator_code, reference_period"),
        {"c": code},
    )
    return {"territory_code": code, "derived_indicators": [dict(r._mapping) for r in derived]}


@router.get("/municipalities/{code}/economic-profile")
async def economic_profile(code: str, db: AsyncSession = Depends(get_db)):
    terr = await db.execute(text("SELECT * FROM silver.territories WHERE code=:c"), {"c": code})
    t = terr.first()
    if not t:
        raise HTTPException(404, "not found")

    gdp = await db.execute(
        text("""
            SELECT o.*, i.code as indicator_code, i.unit
            FROM silver.observations o
            JOIN catalog.indicator_definitions i ON i.code = o.indicator_code
            WHERE o.territory_code = :c AND i.code IN ('municipality_gdp', 'municipality_gdp_per_capita', 'agriculture_gva', 'industry_gva', 'services_gva', 'public_administration_gva')
            ORDER BY o.reference_period
        """),
        {"c": code},
    )

    derived = await db.execute(
        text("SELECT * FROM gold.derived_indicators WHERE territory_code = :c AND indicator_code LIKE '%gdp%' ORDER BY reference_period"),
        {"c": code},
    )

    return {
        "territory": dict(t._mapping),
        "gdp_series": [dict(r._mapping) for r in gdp],
        "derived_indicators": [dict(r._mapping) for r in derived],
    }


@router.get("/municipalities/{code}/tourism-profile")
async def tourism_profile(code: str, db: AsyncSession = Depends(get_db)):
    terr = await db.execute(text("SELECT * FROM silver.territories WHERE code=:c"), {"c": code})
    t = terr.first()
    if not t:
        raise HTTPException(404, "not found")

    providers = await db.execute(
        text("SELECT * FROM silver.tourism_providers WHERE municipality_code=:c"),
        {"c": code},
    )

    derived = await db.execute(
        text("SELECT * FROM gold.derived_indicators WHERE territory_code = :c AND indicator_code LIKE '%per_1000_residents' ORDER BY reference_period"),
        {"c": code},
    )

    return {
        "territory": dict(t._mapping),
        "providers": [dict(r._mapping) for r in providers],
        "derived_indicators": [dict(r._mapping) for r in derived],
    }
