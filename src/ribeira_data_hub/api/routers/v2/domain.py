from typing import Optional
from fastapi import APIRouter, Query, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy import text

from ribeira_data_hub.api.dependencies import get_db, require_scopes

router = APIRouter(prefix="/domain", tags=["domain"])


class IndicatorResponse(BaseModel):
    municipality_code: str
    year: int
    indicator_code: str
    indicator_name: str
    value: float
    unit: str
    metadata: dict


@router.get("/education", summary="Get education indicators (INEP)")
async def get_education(
    municipality_code: Optional[str] = Query(None),
    year: Optional[int] = Query(None),
    indicator_code: Optional[str] = Query(None),
    limit: int = Query(100, le=1000),
    offset: int = Query(0, ge=0),
    db = Depends(get_db),
    _: None = Depends(require_scopes(["domain:read"]))
):
    async with db:
        q = "SELECT * FROM domain.education_inep WHERE 1=1"
        params = {"limit": limit, "offset": offset}

        if municipality_code:
            q += " AND municipality_code = :municipality_code"
            params["municipality_code"] = municipality_code.zfill(7)

        if year:
            q += " AND year = :year"
            params["year"] = year

        if indicator_code:
            q += " AND indicator_code = :indicator_code"
            params["indicator_code"] = indicator_code

        q += " ORDER BY municipality_code, year, indicator_code LIMIT :limit OFFSET :offset"
        result = await db.execute(text(q), params)
        return [dict(row._mapping) for row in result]


@router.get("/employment", summary="Get employment indicators (Novo CAGED)")
async def get_employment(
    municipality_code: Optional[str] = Query(None),
    year: Optional[int] = Query(None),
    month: Optional[int] = Query(None),
    indicator_code: Optional[str] = Query(None),
    category: Optional[str] = Query(None),
    subcategory: Optional[str] = Query(None),
    limit: int = Query(100, le=1000),
    offset: int = Query(0, ge=0),
    db = Depends(get_db),
    _: None = Depends(require_scopes(["domain:read"]))
):
    async with db:
        q = "SELECT * FROM domain.employment_caged WHERE 1=1"
        params = {"limit": limit, "offset": offset}

        if municipality_code:
            q += " AND municipality_code = :municipality_code"
            params["municipality_code"] = municipality_code.zfill(7)

        if year:
            q += " AND year = :year"
            params["year"] = year

        if month:
            q += " AND month = :month"
            params["month"] = month

        if indicator_code:
            q += " AND indicator_code = :indicator_code"
            params["indicator_code"] = indicator_code

        if category:
            q += " AND category = :category"
            params["category"] = category

        if subcategory:
            q += " AND subcategory = :subcategory"
            params["subcategory"] = subcategory

        q += " ORDER BY municipality_code, year, month, indicator_code LIMIT :limit OFFSET :offset"
        result = await db.execute(text(q), params)
        return [dict(row._mapping) for row in result]


@router.get("/labor", summary="Get labor market indicators (RAIS)")
async def get_labor(
    municipality_code: Optional[str] = Query(None),
    year: Optional[int] = Query(None),
    indicator_code: Optional[str] = Query(None),
    category: Optional[str] = Query(None),
    subcategory: Optional[str] = Query(None),
    limit: int = Query(100, le=1000),
    offset: int = Query(0, ge=0),
    db = Depends(get_db),
    _: None = Depends(require_scopes(["domain:read"]))
):
    async with db:
        q = "SELECT * FROM domain.labor_rais WHERE 1=1"
        params = {"limit": limit, "offset": offset}

        if municipality_code:
            q += " AND municipality_code = :municipality_code"
            params["municipality_code"] = municipality_code.zfill(7)

        if year:
            q += " AND year = :year"
            params["year"] = year

        if indicator_code:
            q += " AND indicator_code = :indicator_code"
            params["indicator_code"] = indicator_code

        if category:
            q += " AND category = :category"
            params["category"] = category

        if subcategory:
            q += " AND subcategory = :subcategory"
            params["subcategory"] = subcategory

        q += " ORDER BY municipality_code, year, indicator_code LIMIT :limit OFFSET :offset"
        result = await db.execute(text(q), params)
        return [dict(row._mapping) for row in result]


@router.get("/finance", summary="Get public finance indicators (SICONFI)")
async def get_finance(
    municipality_code: Optional[str] = Query(None),
    year: Optional[int] = Query(None),
    period: Optional[int] = Query(None),
    indicator_code: Optional[str] = Query(None),
    account_code: Optional[str] = Query(None),
    limit: int = Query(100, le=1000),
    offset: int = Query(0, ge=0),
    db = Depends(get_db),
    _: None = Depends(require_scopes(["domain:read"]))
):
    async with db:
        q = "SELECT * FROM domain.finance_siconfi WHERE 1=1"
        params = {"limit": limit, "offset": offset}

        if municipality_code:
            q += " AND municipality_code = :municipality_code"
            params["municipality_code"] = municipality_code.zfill(7)

        if year:
            q += " AND year = :year"
            params["year"] = year

        if period:
            q += " AND period = :period"
            params["period"] = period

        if indicator_code:
            q += " AND indicator_code = :indicator_code"
            params["indicator_code"] = indicator_code

        if account_code:
            q += " AND account_code = :account_code"
            params["account_code"] = account_code

        q += " ORDER BY municipality_code, year, period, indicator_code LIMIT :limit OFFSET :offset"
        result = await db.execute(text(q), params)
        return [dict(row._mapping) for row in result]


@router.get("/weather", summary="Get weather indicators (INMET)")
async def get_weather(
    municipality_code: Optional[str] = Query(None),
    station_code: Optional[str] = Query(None),
    year: Optional[int] = Query(None),
    month: Optional[int] = Query(None),
    day: Optional[int] = Query(None),
    indicator_code: Optional[str] = Query(None),
    limit: int = Query(100, le=1000),
    offset: int = Query(0, ge=0),
    db = Depends(get_db),
    _: None = Depends(require_scopes(["domain:read"]))
):
    async with db:
        q = "SELECT * FROM domain.weather_inmet WHERE 1=1"
        params = {"limit": limit, "offset": offset}

        if municipality_code:
            q += " AND municipality_code = :municipality_code"
            params["municipality_code"] = municipality_code.zfill(7)

        if station_code:
            q += " AND station_code = :station_code"
            params["station_code"] = station_code

        if year:
            q += " AND year = :year"
            params["year"] = year

        if month:
            q += " AND month = :month"
            params["month"] = month

        if day:
            q += " AND day = :day"
            params["day"] = day

        if indicator_code:
            q += " AND indicator_code = :indicator_code"
            params["indicator_code"] = indicator_code

        q += " ORDER BY municipality_code, year, month, day, indicator_code LIMIT :limit OFFSET :offset"
        result = await db.execute(text(q), params)
        return [dict(row._mapping) for row in result]


@router.get("/tourism", summary="Get tourism indicators (Ministério do Turismo)")
async def get_tourism(
    municipality_code: Optional[str] = Query(None),
    year: Optional[int] = Query(None),
    indicator_code: Optional[str] = Query(None),
    category: Optional[str] = Query(None),
    subcategory: Optional[str] = Query(None),
    limit: int = Query(100, le=1000),
    offset: int = Query(0, ge=0),
    db = Depends(get_db),
    _: None = Depends(require_scopes(["domain:read"]))
):
    async with db:
        q = "SELECT * FROM domain.tourism_turismo WHERE 1=1"
        params = {"limit": limit, "offset": offset}

        if municipality_code:
            q += " AND municipality_code = :municipality_code"
            params["municipality_code"] = municipality_code.zfill(7)

        if year:
            q += " AND year = :year"
            params["year"] = year

        if indicator_code:
            q += " AND indicator_code = :indicator_code"
            params["indicator_code"] = indicator_code

        if category:
            q += " AND category = :category"
            params["category"] = category

        if subcategory:
            q += " AND subcategory = :subcategory"
            params["subcategory"] = subcategory

        q += " ORDER BY municipality_code, year, indicator_code LIMIT :limit OFFSET :offset"
        result = await db.execute(text(q), params)
        return [dict(row._mapping) for row in result]


@router.get("/summary/{municipality_code}", summary="Get domain summary for municipality")
async def get_domain_summary(
    municipality_code: str,
    year: Optional[int] = Query(None),
    db = Depends(get_db),
    _: None = Depends(require_scopes(["domain:read"]))
):
    code = municipality_code.zfill(7)
    async with db:
        summary = {"municipality_code": code}

        domains = [
            ("education", "domain.education_inep"),
            ("employment", "domain.employment_caged"),
            ("labor", "domain.labor_rais"),
            ("finance", "domain.finance_siconfi"),
            ("weather", "domain.weather_inmet"),
            ("tourism", "domain.tourism_turismo"),
        ]

        for name, table in domains:
            q = f"SELECT COUNT(*) as count, COUNT(DISTINCT indicator_code) as indicators, MIN(year) as min_year, MAX(year) as max_year FROM {table} WHERE municipality_code = :code"
            params = {"code": code}
            if year:
                q += " AND year = :year"
                params["year"] = year

            result = await db.execute(text(q), params)
            row = result.first()
            summary[name] = {
                "record_count": row.count,
                "indicator_count": row.indicators,
                "year_range": [row.min_year, row.max_year] if row.min_year else None
            }

        return summary