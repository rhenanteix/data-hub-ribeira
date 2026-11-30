from datetime import datetime
from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    Column,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, relationship


class Base(DeclarativeBase):
    pass


class PipelineDefinition(Base):
    __tablename__ = "pipeline_definitions"
    __table_args__ = {"schema": "ops"}

    id = Column(Integer, primary_key=True)
    pipeline_code = Column(String(100), unique=True, nullable=False)
    name = Column(String(200), nullable=False)
    description = Column(Text)
    source = Column(String(100), nullable=False)
    datasets = Column(JSONB, default=list)
    version = Column(String(50), default="1.0.0")
    enabled = Column(Boolean, default=True)
    schedule = Column(String(100))
    timezone = Column(String(50), default="America/Sao_Paulo")
    timeout_seconds = Column(Integer, default=3600)
    retry_policy = Column(JSONB, default=dict)
    concurrency_limit = Column(Integer, default=1)
    territory_scope = Column(JSONB, default=list)
    dependencies = Column(JSONB, default=list)
    pipeline_metadata = Column("metadata", JSONB, default=dict)
    created_at = Column(DateTime(timezone=True), default=datetime.utcnow)
    updated_at = Column(DateTime(timezone=True), default=datetime.utcnow, onupdate=datetime.utcnow)


class PipelineRun(Base):
    __tablename__ = "pipeline_runs"
    __table_args__ = (
        Index("idx_pipeline_runs_code_status", "pipeline_code", "status"),
        Index("idx_pipeline_runs_checksum", "checksum"),
        {"schema": "ops"},
    )

    id = Column(Integer, primary_key=True)
    pipeline_code = Column(String(100), ForeignKey("ops.pipeline_definitions.pipeline_code"))
    prefect_run_id = Column(String(100))
    status = Column(String(30), nullable=False)
    started_at = Column(DateTime(timezone=True), default=datetime.utcnow)
    finished_at = Column(DateTime(timezone=True))
    parameters = Column(JSONB, default=dict)
    territory_codes = Column(JSONB, default=list)
    reference_period = Column(String(50))
    records_received = Column(Integer, default=0)
    records_processed = Column(Integer, default=0)
    records_inserted = Column(Integer, default=0)
    records_updated = Column(Integer, default=0)
    records_ignored = Column(Integer, default=0)
    records_invalid = Column(Integer, default=0)
    bytes_downloaded = Column(BigInteger, default=0)
    error_details = Column(JSONB)
    checksum = Column(String(64))
    version = Column(String(50), default="1.0.0")


class PipelineTaskRun(Base):
    __tablename__ = "pipeline_task_runs"
    __table_args__ = (
        Index("idx_pipeline_task_runs_run_id", "pipeline_run_id"),
        {"schema": "ops"},
    )

    id = Column(Integer, primary_key=True)
    pipeline_run_id = Column(Integer, ForeignKey("ops.pipeline_runs.id"))
    task_name = Column(String(100), nullable=False)
    status = Column(String(30), nullable=False)
    started_at = Column(DateTime(timezone=True), default=datetime.utcnow)
    finished_at = Column(DateTime(timezone=True))
    records_processed = Column(Integer, default=0)
    records_output = Column(Integer, default=0)
    error_details = Column(JSONB)
    input_checksum = Column(String(64))
    output_checksum = Column(String(64))


class PipelineCheckpoint(Base):
    __tablename__ = "pipeline_checkpoints"
    __table_args__ = (
        Index("idx_pipeline_checkpoints_run_task", "pipeline_run_id", "task_name"),
        {"schema": "ops"},
    )

    id = Column(Integer, primary_key=True)
    pipeline_run_id = Column(Integer, ForeignKey("ops.pipeline_runs.id"))
    task_name = Column(String(100), nullable=False)
    checkpoint_key = Column(String(200), nullable=False)
    checkpoint_data = Column(JSONB, nullable=False)
    created_at = Column(DateTime(timezone=True), default=datetime.utcnow)


class ReprocessingRun(Base):
    __tablename__ = "reprocessing_runs"
    __table_args__ = {"schema": "ops"}

    id = Column(Integer, primary_key=True)
    snapshot_id = Column(Integer, ForeignKey("bronze.raw_payloads.id"))
    pipeline_code = Column(String(100), nullable=False)
    status = Column(String(30), nullable=False)
    dry_run = Column(Boolean, default=False)
    force = Column(Boolean, default=False)
    started_at = Column(DateTime(timezone=True), default=datetime.utcnow)
    finished_at = Column(DateTime(timezone=True))
    differences = Column(JSONB)
    error_details = Column(JSONB)
    version = Column(String(50))


class DataFreshness(Base):
    __tablename__ = "data_freshness"
    __table_args__ = (
        Index("idx_data_freshness_dataset", "dataset_code"),
        {"schema": "ops"},
    )

    id = Column(Integer, primary_key=True)
    dataset_code = Column(String(100), nullable=False)
    territory_code = Column(String(20), nullable=False)
    state = Column(String(30), nullable=False)
    latest_period = Column(String(50))
    latest_update = Column(DateTime(timezone=True))
    observation_count = Column(Integer, default=0)
    policy = Column(JSONB, default=dict)
    checked_at = Column(DateTime(timezone=True), default=datetime.utcnow)

    __table_args__ = (
        Index("idx_data_freshness_dataset_territory", "dataset_code", "territory_code", unique=True),
        {"schema": "ops"},
    )


class StorageObject(Base):
    __tablename__ = "storage_objects"
    __table_args__ = (
        Index("idx_storage_objects_bucket_key", "bucket", "object_key", unique=True),
        Index("idx_storage_objects_checksum", "checksum"),
        {"schema": "bronze"},
    )

    id = Column(Integer, primary_key=True)
    run_id = Column(Integer, ForeignKey("ops.pipeline_runs.id"))
    bucket = Column(String(200), nullable=False)
    object_key = Column(String(1000), nullable=False)
    checksum = Column(String(64), nullable=False)
    size_bytes = Column(BigInteger, nullable=False)
    format = Column(String(20), nullable=False)
    version = Column(String(50))
    created_at = Column(DateTime(timezone=True), default=datetime.utcnow)
    dataset = Column(String(100))
    execution_id = Column(Integer)
    persistence_state = Column(String(30), default="pending")


class TransformationRun(Base):
    __tablename__ = "transformation_runs"
    __table_args__ = (
        Index("idx_transformation_runs_pipeline", "pipeline_run_id"),
        {"schema": "silver"},
    )

    id = Column(Integer, primary_key=True)
    pipeline_run_id = Column(Integer, ForeignKey("ops.pipeline_runs.id"))
    bronze_snapshot_id = Column(Integer, ForeignKey("bronze.raw_payloads.id"))
    dataset = Column(String(100), nullable=False)
    version = Column(String(50), nullable=False)
    object_key = Column(String(1000))
    checksum = Column(String(64))
    records_input = Column(Integer, default=0)
    records_output = Column(Integer, default=0)
    records_invalid = Column(Integer, default=0)
    started_at = Column(DateTime(timezone=True), default=datetime.utcnow)
    finished_at = Column(DateTime(timezone=True))
    status = Column(String(30), nullable=False)


class Publication(Base):
    __tablename__ = "publications"
    __table_args__ = (
        Index("idx_publications_dataset_version", "dataset", "version", unique=True),
        {"schema": "gold"},
    )

    id = Column(Integer, primary_key=True)
    dataset = Column(String(100), nullable=False)
    version = Column(String(50), nullable=False)
    object_key = Column(String(1000))
    checksum = Column(String(64))
    territory_codes = Column(JSONB, default=list)
    reference_period = Column(String(50))
    records_count = Column(Integer, default=0)
    published_at = Column(DateTime(timezone=True), default=datetime.utcnow)
    status = Column(String(30), default="published")


class DerivedIndicator(Base):
    __tablename__ = "derived_indicators"
    __table_args__ = (
        Index("idx_derived_indicators_territory", "territory_code"),
        Index("idx_derived_indicators_unique", "territory_code", "indicator_code", "reference_period", unique=True),
        {"schema": "gold"},
    )

    id = Column(Integer, primary_key=True)
    territory_code = Column(String(20), ForeignKey("silver.territories.code"))
    indicator_code = Column(String(100), nullable=False)
    reference_period = Column(String(50), nullable=False)
    value = Column(Integer)
    unit = Column(String(50), nullable=False)
    methodology = Column(Text)
    source_periods = Column(JSONB)
    generated_at = Column(DateTime(timezone=True), default=datetime.utcnow)
    version = Column(String(50))


class IndicatorDependency(Base):
    __tablename__ = "indicator_dependencies"
    __table_args__ = (
        Index("idx_indicator_deps_unique", "indicator_code", "depends_on_indicator_code", "dependency_type", unique=True),
        {"schema": "catalog"},
    )

    id = Column(Integer, primary_key=True)
    indicator_code = Column(String(100), ForeignKey("catalog.indicator_definitions.code"))
    depends_on_indicator_code = Column(String(100), ForeignKey("catalog.indicator_definitions.code"))
    dependency_type = Column(String(50), nullable=False)
    dependency_metadata = Column(JSONB, default=dict)


class PipelineLock(Base):
    __tablename__ = "pipeline_locks"
    __table_args__ = {"schema": "ops"}

    lock_key = Column(String(200), primary_key=True)
    acquired_at = Column(DateTime(timezone=True), default=datetime.utcnow)