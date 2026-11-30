from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..dependencies import get_current_user, get_db, require_scopes
from ...quality.validators import (
    DataContract,
    ValidationRule,
    get_data_contracts,
    save_validation_result,
    record_data_quality_metric,
    validate_observation,
)
from ...security.auth import User, APIKey

router = APIRouter(prefix="/quality", tags=["data quality"])


class ValidationRequest(BaseModel):
    contract_name: str
    contract_version: str
    data: list[dict]
    pipeline_run_id: int | None = None
    dataset_code: str
    layer: str
    territory_codes: list[str]
    reference_period: str | None = None


class ValidationResponse(BaseModel):
    contract_name: str
    contract_version: str
    total_records: int
    total_rules: int
    passed_rules: int
    failed_rules: int
    warning_rules: int
    error_rules: int
    results: list[dict]
    overall_status: str
    validated_at: str


class DataContractResponse(BaseModel):
    name: str
    version: str
    dataset_code: str | None
    layer: str | None
    description: str
    rules: list[dict]


class DataQualityMetricRequest(BaseModel):
    dataset_code: str
    territory_code: str | None = None
    indicator_code: str | None = None
    metric_name: str
    metric_value: float
    threshold_value: float | None = None
    threshold_type: str | None = None
    status: str = "ok"
    reference_period: str | None = None


@router.get("/contracts", response_model=list[DataContractResponse])
async def list_data_contracts(
    enabled_only: bool = True,
    current: User | APIKey = Depends(require_scopes("admin", "quality:read")),
):
    contracts = await get_data_contracts(enabled_only)
    return [
        DataContractResponse(
            name=c.name,
            version=c.version,
            dataset_code=c.dataset_code,
            layer=c.layer,
            description=c.description,
            rules=[
                {
                    "rule_name": r.rule_name,
                    "rule_type": r.rule_type,
                    "column_name": r.column_name,
                    "parameters": r.parameters,
                    "severity": r.severity,
                    "description": r.description,
                }
                for r in c.rules
            ],
        )
        for c in contracts
    ]


@router.post("/validate", response_model=ValidationResponse)
async def validate_data(
    request: ValidationRequest,
    current: User | APIKey = Depends(require_scopes("admin", "quality:write")),
):
    contracts = await get_data_contracts(False)
    contract = next((c for c in contracts if c.name == request.contract_name and c.version == request.contract_version), None)
    if not contract:
        raise HTTPException(status_code=404, detail="Data contract not found")

    result = contract.validate(request.data)

    await save_validation_result(
        contract_id=0,  # Would need contract_id from DB
        pipeline_run_id=request.pipeline_run_id,
        dataset_code=request.dataset_code,
        layer=request.layer,
        territory_codes=request.territory_codes,
        reference_period=request.reference_period,
        total_records=result["total_records"],
        passed_records=result["passed_rules"],
        failed_records=result["failed_rules"],
        warning_records=result["warning_rules"],
        results=result["results"],
        status=result["overall_status"],
        execution_time_ms=0,
    )

    return ValidationResponse(**result)


@router.post("/metrics")
async def record_quality_metric(
    request: DataQualityMetricRequest,
    current: User | APIKey = Depends(require_scopes("admin", "quality:write")),
):
    await record_data_quality_metric(
        dataset_code=request.dataset_code,
        territory_code=request.territory_code,
        indicator_code=request.indicator_code,
        metric_name=request.metric_name,
        metric_value=request.metric_value,
        threshold_value=request.threshold_value,
        threshold_type=request.threshold_type,
        status=request.status,
        reference_period=request.reference_period,
    )
    return {"message": "Metric recorded"}


@router.get("/metrics")
async def get_quality_metrics(
    dataset_code: str = Query(...),
    territory_code: str | None = None,
    indicator_code: str | None = None,
    limit: int = Query(100, le=1000),
    current: User | APIKey = Depends(require_scopes("admin", "quality:read")),
):
    from ..core.database import SessionLocal

    conditions = ["dataset_code = :dataset"]
    params = {"dataset": dataset_code, "limit": limit}

    if territory_code:
        conditions.append("territory_code = :territory")
        params["territory"] = territory_code
    if indicator_code:
        conditions.append("indicator_code = :indicator")
        params["indicator"] = indicator_code

    where_clause = "WHERE " + " AND ".join(conditions)

    async with SessionLocal() as session:
        result = await session.execute(
            text(f"""
                SELECT * FROM quality.data_quality_metrics
                {where_clause}
                ORDER BY measured_at DESC
                LIMIT :limit
            """),
            params,
        )
        return [dict(row._mapping) for row in result]


@router.get("/validation-history")
async def get_validation_history(
    dataset_code: str | None = None,
    layer: str | None = None,
    limit: int = Query(50, le=200),
    current: User | APIKey = Depends(require_scopes("admin", "quality:read")),
):
    from ..core.database import SessionLocal

    conditions = []
    params = {"limit": limit}

    if dataset_code:
        conditions.append("dataset_code = :dataset")
        params["dataset"] = dataset_code
    if layer:
        conditions.append("layer = :layer")
        params["layer"] = layer

    where_clause = "WHERE " + " AND ".join(conditions) if conditions else ""

    async with SessionLocal() as session:
        result = await session.execute(
            text(f"""
                SELECT * FROM quality.validation_results
                {where_clause}
                ORDER BY validated_at DESC
                LIMIT :limit
            """),
            params,
        )
        return [dict(row._mapping) for row in result]