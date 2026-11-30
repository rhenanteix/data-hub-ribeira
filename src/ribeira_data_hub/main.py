from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from .api.routers import access, auth, datasets, geospatial, governance, health, indicators, integration, municipalities, quality, sources, summary
from .api.dependencies import audit_middleware
from .core.config import settings

app = FastAPI(title=settings.app_name, version=settings.app_version)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.middleware("http")(audit_middleware)

app.include_router(health.router)
app.include_router(auth.router, prefix="/api/v1")
app.include_router(municipalities.router, prefix="/api/v1")
app.include_router(indicators.router, prefix="/api/v1")
app.include_router(sources.router, prefix="/api/v1")
app.include_router(datasets.router, prefix="/api/v1")
app.include_router(summary.router, prefix="/api/v1")
app.include_router(geospatial.router, prefix="/api/v1")
app.include_router(quality.router, prefix="/api/v1")
app.include_router(governance.router, prefix="/api/v1")
app.include_router(access.router, prefix="/api/v1")
app.include_router(integration.router, prefix="/api/v1")