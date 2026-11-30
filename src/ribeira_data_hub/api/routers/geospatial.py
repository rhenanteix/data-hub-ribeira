from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..dependencies import get_db

router = APIRouter(prefix="/geo", tags=["geospatial"])


class GeometryResponse(BaseModel):
    type: str
    coordinates: list


class MunicipalityGeometryOut(BaseModel):
    territory_code: str
    territory_name: str
    uf: str
    geometry: dict
    geometry_simplified: dict | None = None
    area_km2: float | None = None
    centroid: dict | None = None
    bbox: dict | None = None


class NeighborOut(BaseModel):
    neighbor_code: str
    neighbor_name: str
    shared_border_length_km: float | None = None


class RegionalGroupOut(BaseModel):
    code: str
    name: str
    level: str
    uf: str | None = None
    member_count: int
    geometry: dict | None = None


class SpatialIndicatorOut(BaseModel):
    indicator_code: str
    reference_period: str
    value: float | None
    unit: str | None
    methodology: str | None


@router.get("/municipalities/{code}/geometry", response_model=MunicipalityGeometryOut)
async def get_municipality_geometry(
    code: str,
    simplified: bool = Query(False, description="Return simplified geometry"),
    db: AsyncSession = Depends(get_db),
):
    res = await db.execute(
        text("""
            SELECT mg.territory_code, t.name, t.uf,
                   ST_AsGeoJSON(mg.geometry) as geometry,
                   ST_AsGeoJSON(mg.geometry_simplified) as geometry_simplified,
                   mg.area_km2,
                   ST_AsGeoJSON(mg.centroid) as centroid,
                   ST_AsGeoJSON(mg.bbox) as bbox
            FROM silver.municipality_geometries mg
            JOIN silver.territories t ON t.code = mg.territory_code
            WHERE mg.territory_code = :code
        """),
        {"code": code},
    )
    row = res.first()
    if not row:
        raise HTTPException(404, "Municipality geometry not found")

    geometry = row.geometry
    geometry_simplified = row.geometry_simplified if simplified else None

    import json
    return {
        "territory_code": row.territory_code,
        "territory_name": row.name,
        "uf": row.uf,
        "geometry": json.loads(geometry) if geometry else None,
        "geometry_simplified": json.loads(geometry_simplified) if geometry_simplified else None,
        "area_km2": float(row.area_km2) if row.area_km2 else None,
        "centroid": json.loads(row.centroid) if row.centroid else None,
        "bbox": json.loads(row.bbox) if row.bbox else None,
    }


@router.get("/municipalities/{code}/neighbors", response_model=list[NeighborOut])
async def get_municipality_neighbors(
    code: str,
    db: AsyncSession = Depends(get_db),
):
    res = await db.execute(
        text("""
            SELECT ta.neighbor_code, t.name, ta.shared_border_length_km
            FROM silver.territory_adjacency ta
            JOIN silver.territories t ON t.code = ta.neighbor_code
            WHERE ta.territory_code = :code
            ORDER BY t.name
        """),
        {"code": code},
    )
    return [
        {
            "neighbor_code": row.neighbor_code,
            "neighbor_name": row.name,
            "shared_border_length_km": float(row.shared_border_length_km) if row.shared_border_length_km else None,
        }
        for row in res
    ]


@router.get("/regional-groups", response_model=list[RegionalGroupOut])
async def list_regional_groups(
    level: str | None = Query(None, description="Filter by level: immediate, intermediate, micro, meso"),
    uf: str | None = Query(None, description="Filter by UF"),
    include_geometry: bool = Query(False, description="Include geometry"),
    db: AsyncSession = Depends(get_db),
):
    q = """
        SELECT rg.code, rg.name, rg.level, rg.uf,
               jsonb_array_length(rg.member_codes) as member_count,
               ST_AsGeoJSON(rg.geometry) as geometry
        FROM silver.regional_groups rg
        WHERE 1=1
    """
    params = {}
    if level:
        q += " AND rg.level = :level"
        params["level"] = level
    if uf:
        q += " AND rg.uf = :uf"
        params["uf"] = uf
    q += " ORDER BY rg.level, rg.code"

    res = await db.execute(text(q), params)

    import json
    results = []
    for row in res:
        geom = row.geometry if include_geometry else None
        results.append({
            "code": row.code,
            "name": row.name,
            "level": row.level,
            "uf": row.uf,
            "member_count": row.member_count,
            "geometry": json.loads(geom) if geom else None,
        })
    return results


@router.get("/regional-groups/{code}", response_model=RegionalGroupOut)
async def get_regional_group(
    code: str,
    include_geometry: bool = Query(False, description="Include geometry"),
    db: AsyncSession = Depends(get_db),
):
    res = await db.execute(
        text("""
            SELECT rg.code, rg.name, rg.level, rg.uf,
                   jsonb_array_length(rg.member_codes) as member_count,
                   ST_AsGeoJSON(rg.geometry) as geometry
            FROM silver.regional_groups rg
            WHERE rg.code = :code
        """),
        {"code": code},
    )
    row = res.first()
    if not row:
        raise HTTPException(404, "Regional group not found")

    import json
    geom = row.geometry if include_geometry else None
    return {
        "code": row.code,
        "name": row.name,
        "level": row.level,
        "uf": row.uf,
        "member_count": row.member_count,
        "geometry": json.loads(geom) if geom else None,
    }


@router.get("/regional-groups/{code}/members")
async def get_regional_group_members(
    code: str,
    db: AsyncSession = Depends(get_db),
):
    res = await db.execute(
        text("""
            SELECT rg.member_codes
            FROM silver.regional_groups rg
            WHERE rg.code = :code
        """),
        {"code": code},
    )
    row = res.first()
    if not row:
        raise HTTPException(404, "Regional group not found")

    member_codes = row.member_codes or []
    if not member_codes:
        return {"members": []}

    members_res = await db.execute(
        text("""
            SELECT code, name, uf FROM silver.territories
            WHERE code = ANY(:codes)
            ORDER BY code
        """),
        {"codes": member_codes},
    )

    return {
        "members": [{"code": r.code, "name": r.name, "uf": r.uf} for r in members_res]
    }


@router.get("/municipalities/{code}/spatial-indicators", response_model=list[SpatialIndicatorOut])
async def get_municipality_spatial_indicators(
    code: str,
    indicator: str | None = Query(None, description="Filter by indicator code"),
    period: str | None = Query(None, description="Reference period"),
    db: AsyncSession = Depends(get_db),
):
    q = """
        SELECT indicator_code, reference_period, value, unit, methodology
        FROM gold.spatial_indicators
        WHERE territory_code = :code
    """
    params = {"code": code}
    if indicator:
        q += " AND indicator_code = :indicator"
        params["indicator"] = indicator
    if period:
        q += " AND reference_period = :period"
        params["period"] = period
    q += " ORDER BY indicator_code, reference_period"

    res = await db.execute(text(q), params)
    return [
        {
            "indicator_code": row.indicator_code,
            "reference_period": row.reference_period,
            "value": float(row.value) if row.value is not None else None,
            "unit": row.unit,
            "methodology": row.methodology,
        }
        for row in res
    ]


@router.get("/municipalities/{code}/centroid")
async def get_municipality_centroid(
    code: str,
    db: AsyncSession = Depends(get_db),
):
    res = await db.execute(
        text("""
            SELECT ST_AsGeoJSON(centroid) as centroid
            FROM silver.municipality_geometries
            WHERE territory_code = :code
        """),
        {"code": code},
    )
    row = res.first()
    if not row or not row.centroid:
        raise HTTPException(404, "Centroid not found")

    import json
    return json.loads(row.centroid)


@router.get("/municipalities/{code}/bbox")
async def get_municipality_bbox(
    code: str,
    db: AsyncSession = Depends(get_db),
):
    res = await db.execute(
        text("""
            SELECT ST_AsGeoJSON(bbox) as bbox
            FROM silver.municipality_geometries
            WHERE territory_code = :code
        """),
        {"code": code},
    )
    row = res.first()
    if not row or not row.bbox:
        raise HTTPException(404, "BBox not found")

    import json
    return json.loads(row.bbox)


@router.get("/distance")
async def calculate_distance(
    from_code: str = Query(..., description="Origin municipality code"),
    to_code: str = Query(..., description="Destination municipality code"),
    db: AsyncSession = Depends(get_db),
):
    res = await db.execute(
        text("""
            SELECT ST_Distance(mg1.centroid::geography, mg2.centroid::geography) / 1000.0 as distance_km
            FROM silver.municipality_geometries mg1
            JOIN silver.municipality_geometries mg2 ON mg2.territory_code = :to_code
            WHERE mg1.territory_code = :from_code
        """),
        {"from_code": from_code, "to_code": to_code},
    )
    row = res.first()
    if not row or row.distance_km is None:
        raise HTTPException(404, "Cannot calculate distance")

    return {
        "from": from_code,
        "to": to_code,
        "distance_km": float(row.distance_km),
    }


@router.get("/within-distance")
async def municipalities_within_distance(
    code: str = Query(..., description="Reference municipality code"),
    distance_km: float = Query(..., description="Distance in kilometers"),
    db: AsyncSession = Depends(get_db),
):
    res = await db.execute(
        text("""
            SELECT t.code, t.name, t.uf,
                   ST_Distance(mg1.centroid::geography, mg2.centroid::geography) / 1000.0 as distance_km
            FROM silver.municipality_geometries mg1
            JOIN silver.municipality_geometries mg2
                ON ST_DWithin(mg1.centroid::geography, mg2.centroid::geography, :dist_m)
            JOIN silver.territories t ON t.code = mg2.territory_code
            WHERE mg1.territory_code = :code
            AND mg2.territory_code != :code
            ORDER BY distance_km
        """),
        {"code": code, "dist_m": distance_km * 1000},
    )

    return [
        {
            "code": row.code,
            "name": row.name,
            "uf": row.uf,
            "distance_km": float(row.distance_km),
        }
        for row in res
    ]