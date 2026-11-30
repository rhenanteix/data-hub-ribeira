from fastapi import FastAPI

from .api.routers import health, indicators, municipalities, sources
from .core.config import settings

app = FastAPI(title=settings.app_name, version=settings.app_version)
app.include_router(health.router)
app.include_router(municipalities.router, prefix="/api/v1")
app.include_router(indicators.router, prefix="/api/v1")
app.include_router(sources.router, prefix="/api/v1")
