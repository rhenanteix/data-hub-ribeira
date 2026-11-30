from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field


class PipelineStatus(StrEnum):
    SCHEDULED = "scheduled"
    RUNNING = "running"
    SUCCESS = "success"
    PARTIAL_SUCCESS = "partial_success"
    FAILED = "failed"
    CANCELLED = "cancelled"


class PipelineRetryPolicy(BaseModel):
    max_retries: int = 2
    retry_delay_seconds: int = 60
    exponential_backoff: bool = True
    max_retry_delay_seconds: int = 3600


class PipelineConfig(BaseModel):
    pipeline_code: str
    name: str
    description: str
    source: str
    datasets: list[str]
    version: str = "1.0.0"
    enabled: bool = True
    schedule: str | None = None
    timezone: str = "America/Sao_Paulo"
    timeout_seconds: int = 3600
    retry_policy: PipelineRetryPolicy = Field(default_factory=PipelineRetryPolicy)
    concurrency_limit: int = 1
    territory_scope: list[str] = Field(default_factory=lambda: ["3542602", "3514809"])
    dependencies: list[str] = Field(default_factory=list)
    metadata: dict[str, Any] = Field(default_factory=dict)


class PipelineRun(BaseModel):
    id: int | None = None
    pipeline_code: str
    prefect_run_id: str | None = None
    status: PipelineStatus = PipelineStatus.SCHEDULED
    started_at: datetime | None = None
    finished_at: datetime | None = None
    parameters: dict[str, Any] = Field(default_factory=dict)
    territory_codes: list[str] = Field(default_factory=list)
    reference_period: str | None = None
    records_received: int = 0
    records_processed: int = 0
    records_inserted: int = 0
    records_updated: int = 0
    records_ignored: int = 0
    records_invalid: int = 0
    bytes_downloaded: int = 0
    error_details: dict[str, Any] | None = None
    checksum: str | None = None
    version: str = "1.0.0"
    bronze_snapshot_id: int | None = None


class PipelineTaskRun(BaseModel):
    id: int | None = None
    pipeline_run_id: int
    task_name: str
    status: PipelineStatus = PipelineStatus.SCHEDULED
    started_at: datetime | None = None
    finished_at: datetime | None = None
    records_processed: int = 0
    records_output: int = 0
    error_details: dict[str, Any] | None = None
    input_checksum: str | None = None
    output_checksum: str | None = None


class PipelineCheckpoint(BaseModel):
    id: int | None = None
    pipeline_run_id: int
    task_name: str
    checkpoint_key: str
    checkpoint_data: dict[str, Any]
    created_at: datetime = Field(default_factory=datetime.utcnow)


class BackfillConfig(BaseModel):
    source: str
    indicator: str
    municipalities: list[str]
    start_period: str
    end_period: str
    batch_size: int = 5


class ReprocessConfig(BaseModel):
    snapshot_id: int
    dry_run: bool = False
    force: bool = False


class FreshnessPolicy(BaseModel):
    dataset: str
    max_age_days: int
    grace_period_days: int = 0
    reference_field: str = "reference_period"