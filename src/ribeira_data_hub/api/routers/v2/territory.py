from typing import Optional
from fastapi import APIRouter, Query, Depends, HTTPException, Body
from pydantic import BaseModel
from sqlalchemy import text

from ribeira_data_hub.api.dependencies import get_db, require_scopes
from ribeira_data_hub.territory.resolver import territory_resolver, TerritoryResolution

router = APIRouter(prefix="/territory", tags=["territory"])


class ResolutionRequest(BaseModel):
    value: str
    type: str = "auto"


class ResolutionResponse(BaseModel):
    input_type: str
    input_value: str
    resolved_code: Optional[str]
    resolved_name: Optional[str]
    resolved_uf: Optional[str]
    resolution_type: str
    confidence: float
    alternatives: list


class BulkResolutionRequest(BaseModel):
    values: list[str]
    type: str = "auto"


@router.post("/resolve", response_model=ResolutionResponse, summary="Resolve territory code/name")
async def resolve_territory(
    request: ResolutionRequest,
    db = Depends(get_db),
    _: None = Depends(require_scopes(["territory:read"]))
):
    result = await territory_resolver.resolve(request.value, request.type)
    return result


@router.post("/bulk-resolve", response_model=list[ResolutionResponse], summary="Bulk resolve territories")
async def bulk_resolve_territory(
    request: BulkResolutionRequest,
    db = Depends(get_db),
    _: None = Depends(require_scopes(["territory:read"]))
):
    inputs = [(v, request.type) for v in request.values]
    results = await territory_resolver.bulk_resolve(inputs)
    return results


@router.get("/municipalities", summary="List municipalities")
async def list_municipalities(
    uf: Optional[str] = Query(None, description="Filter by UF"),
    name: Optional[str] = Query(None, description="Filter by name (partial)"),
    limit: int = Query(100, le=1000),
    offset: int = Query(0, ge=0),
    db = Depends(get_db),
    _: None = Depends(require_scopes(["territory:read"]))
):
    async with db:
        q = "SELECT code_ibge7, code_ibge6, name, uf, population, area_km2 FROM territory.municipality_codes WHERE is_active = true"
        params = {"limit": limit, "offset": offset}

        if uf:
            q += " AND uf = :uf"
            params["uf"] = uf.upper()

        if name:
            q += " AND name ILIKE :name"
            params["name"] = f"%{name}%"

        q += " ORDER BY name LIMIT :limit OFFSET :offset"
        result = await db.execute(text(q), params)
        return [dict(row._mapping) for row in result]


@router.get("/municipalities/{code}", summary="Get municipality details")
async def get_municipality(
    code: str,
    db = Depends(get_db),
    _: None = Depends(require_scopes(["territory:read"]))
):
    code7 = code.zfill(7)
    async with db:
        result = await db.execute(text("""
            SELECT * FROM territory.municipality_codes WHERE code_ibge7 = :code
        """), {"code": code7})
        row = result.first()
        if not row:
            raise HTTPException(status_code=404, detail="Municipality not found")
        return dict(row._mapping)


@router.get("/hierarchy", summary="List territory hierarchy")
async def list_hierarchy(
    level: Optional[str] = Query(None),
    parent_code: Optional[str] = Query(None),
    uf: Optional[str] = Query(None),
    limit: int = Query(100, le=1000),
    db = Depends(get_db),
    _: None = Depends(require_scopes(["territory:read"]))
):
    async with db:
        q = "SELECT code, name, level, parent_code, uf FROM territory.territory_hierarchy WHERE 1=1"
        params = {"limit": limit}

        if level:
            q += " AND level = :level"
            params["level"] = level

        if parent_code:
            q += " AND parent_code = :parent_code"
            params["parent_code"] = parent_code

        if uf:
            q += " AND uf = :uf"
            params["uf"] = uf.upper()

        q += " ORDER BY level, code LIMIT :limit"
        result = await db.execute(text(q), params)
        return [dict(row._mapping) for row in result]


@router.get("/hierarchy/{code}", summary="Get territory hierarchy node")
async def get_hierarchy_node(
    code: str,
    db = Depends(get_db),
    _: None = Depends(require_scopes(["territory:read"]))
):
    async with db:
        result = await db.execute(text("""
            SELECT * FROM territory.territory_hierarchy WHERE code = :code
        """), {"code": code})
        row = result.first()
        if not row:
            raise HTTPException(status_code=404, detail="Territory not found")
        return dict(row._mapping)


@router.post("/populate", summary="Populate territory codes from IBGE")
async def populate_territory(
    db = Depends(get_db),
    _: None = Depends(require_scopes(["territory:admin"]))
):
    await territory_resolver.populate_from_ibge()
    return {"success": True, "message": "Territory codes populated from IBGE"}


@router.get("/resolver-cache", summary="List resolver cache")
async def list_resolver_cache(
    input_type: Optional[str] = Query(None),
    limit: int = Query(100, le=1000),
    db = Depends(get_db),
    _: None = Depends(require_scopes(["territory:read"]))
):
    async with db:
        q = "SELECT * FROM territory.resolver_cache WHERE 1=1"
        params = {"limit": limit}

        if input_type:
            q += " AND input_type = :input_type"
            params["input_type"] = input_type

        q += " ORDER BY created_at DESC LIMIT :limit"
        result = await db.execute(text(q), params)
        return [dict(row._mapping) for row in result]


@router.get("/coverage", summary="Get data coverage by domain")
async def get_coverage(
    domain: Optional[str] = Query(None),
    year: Optional[int] = Query(None),
    db = Depends(get_db),
    _: None = Depends(require_scopes(["territory:read"]))
):
    domain_tables = {
        "education": "domain.education_inep",
        "employment": "domain.employment_caged",
        "labor": "domain.labor_rais",
        "finance": "domain.finance_siconfi",
        "weather": "domain.weather_inmet",
        "tourism": "domain.tourism_turismo",
    }

    async with db:
        results = {}
        for d, table in domain_tables.items():
            if domain and d != domain:
                continue

            q = f"SELECT COUNT(DISTINCT municipality_code) as muni_count, COUNT(*) as record_count, MIN(year) as min_year, MAX(year) as max_year FROM {table}"
            params = {}
            if year:
                q += " WHERE year = :year"
                params["year"] = year

            result = await db.execute(text(q), params)
            row = result.first()
            results[d] = {
                "municipality_count": row.muni_count,
                "record_count": row.record_count,
                "year_range": [row.min_year, row.max_year] if row.min_year else None
            }

        return results