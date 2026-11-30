from fastapi import APIRouter, Depends
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..dependencies import get_db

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
        from fastapi import HTTPException

        raise HTTPException(404, "not found")
    return dict(row._mapping)
