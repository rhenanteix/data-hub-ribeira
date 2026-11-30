from fastapi import APIRouter, Depends
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..dependencies import get_db

router = APIRouter()


@router.get("/sources")
async def list_sources(db: AsyncSession = Depends(get_db)):
    res = await db.execute(
        text("SELECT code, name, base_url FROM catalog.data_sources ORDER BY code")
    )
    return [dict(r._mapping) for r in res]
