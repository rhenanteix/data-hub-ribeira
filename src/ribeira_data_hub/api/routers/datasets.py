from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from typing import Optional

from ..dependencies import get_db
from ...monitoring.freshness import check_dataset_freshness, get_freshness_status

router = APIRouter()


@router.get("/datasets")
async def list_datasets(db: AsyncSession = Depends(get_db)):
    res = await db.execute(text("SELECT id, external_id, name FROM catalog.datasets ORDER BY id"))
    return [dict(r._mapping) for r in res]


@router.get("/datasets/{dataset_id}")
async def get_dataset(dataset_id: int, db: AsyncSession = Depends(get_db)):
    res = await db.execute(text("SELECT * FROM catalog.datasets WHERE id=:i"), {"i": dataset_id})
    row = res.first()
    if not row:
        raise HTTPException(404, "not found")
    return dict(row._mapping)


@router.get("/datasets/{dataset_id}/freshness")
async def dataset_freshness(
    dataset_id: int,
    territory: Optional[str] = Query(None, description="Municipality code"),
    db: AsyncSession = Depends(get_db),
):
    res = await db.execute(text("SELECT external_id FROM catalog.datasets WHERE id=:i"), {"i": dataset_id})
    row = res.first()
    if not row:
        raise HTTPException(404, "not found")

    dataset_code = row.external_id
    territory_codes = [territory] if territory else None

    result = await get_freshness_status(dataset_code, territory)
    return result
