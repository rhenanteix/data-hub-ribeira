from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from .schemas import PipelineConfig, PipelineRun, PipelineStatus


@dataclass
class PipelineContext:
    pipeline_code: str
    pipeline_config: PipelineConfig
    run: PipelineRun
    parameters: dict[str, Any] = field(default_factory=dict)
    territory_codes: list[str] = field(default_factory=list)
    reference_period: str | None = None
    bronze_snapshot_id: int | None = None
    bronze_object_key: str | None = None
    bronze_checksum: str | None = None
    silver_version: str | None = None
    silver_object_key: str | None = None
    gold_version: str | None = None
    gold_object_key: str | None = None
    records_received: int = 0
    records_processed: int = 0
    records_inserted: int = 0
    records_updated: int = 0
    records_ignored: int = 0
    records_invalid: int = 0
    bytes_downloaded: int = 0
    errors: list[dict[str, Any]] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)
    started_at: datetime = field(default_factory=datetime.utcnow)

    def add_error(self, task: str, message: str, details: dict[str, Any] = None):
        self.errors.append({
            "task": task,
            "message": message,
            "details": details or {},
            "timestamp": datetime.utcnow().isoformat(),
        })

    def has_errors(self) -> bool:
        return len(self.errors) > 0

    def update_status(self, status: PipelineStatus):
        self.run.status = status
        if status in (PipelineStatus.SUCCESS, PipelineStatus.PARTIAL_SUCCESS, PipelineStatus.FAILED, PipelineStatus.CANCELLED):
            self.run.finished_at = datetime.utcnow()

    def to_dict(self) -> dict[str, Any]:
        return {
            "pipeline_code": self.pipeline_code,
            "run_id": self.run.id,
            "status": self.run.status.value,
            "parameters": self.parameters,
            "territory_codes": self.territory_codes,
            "reference_period": self.reference_period,
            "bronze_snapshot_id": self.bronze_snapshot_id,
            "bronze_object_key": self.bronze_object_key,
            "bronze_checksum": self.bronze_checksum,
            "silver_version": self.silver_version,
            "silver_object_key": self.silver_object_key,
            "gold_version": self.gold_version,
            "gold_object_key": self.gold_object_key,
            "records_received": self.records_received,
            "records_processed": self.records_processed,
            "records_inserted": self.records_inserted,
            "records_updated": self.records_updated,
            "records_ignored": self.records_ignored,
            "records_invalid": self.records_invalid,
            "bytes_downloaded": self.bytes_downloaded,
            "errors": self.errors,
            "metadata": self.metadata,
            "started_at": self.started_at.isoformat(),
            "finished_at": self.run.finished_at.isoformat() if self.run.finished_at else None,
        }