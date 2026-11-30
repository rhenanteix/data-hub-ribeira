"""phase03 pipelines and medallion
Revision ID: 0003
"""

from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("CREATE SCHEMA IF NOT EXISTS gold")
    op.execute("""
    CREATE TABLE IF NOT EXISTS ops.pipeline_definitions (
        id SERIAL PRIMARY KEY,
        pipeline_code VARCHAR(100) UNIQUE NOT NULL,
        name VARCHAR(200) NOT NULL,
        description TEXT,
        source VARCHAR(100) NOT NULL,
        datasets JSONB DEFAULT '[]'::jsonb,
        version VARCHAR(50) NOT NULL DEFAULT '1.0.0',
        enabled BOOLEAN DEFAULT true,
        schedule VARCHAR(100),
        timezone VARCHAR(50) DEFAULT 'America/Sao_Paulo',
        timeout_seconds INTEGER DEFAULT 3600,
        retry_policy JSONB DEFAULT '{"max_retries": 2, "retry_delay_seconds": 60, "exponential_backoff": true, "max_retry_delay_seconds": 3600}'::jsonb,
        concurrency_limit INTEGER DEFAULT 1,
        territory_scope JSONB DEFAULT '[]'::jsonb,
        dependencies JSONB DEFAULT '[]'::jsonb,
        metadata JSONB DEFAULT '{}'::jsonb,
        created_at TIMESTAMPTZ DEFAULT now(),
        updated_at TIMESTAMPTZ DEFAULT now()
    );

    CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
        id SERIAL PRIMARY KEY,
        pipeline_code VARCHAR(100) REFERENCES ops.pipeline_definitions(pipeline_code),
        prefect_run_id VARCHAR(100),
        status VARCHAR(30) NOT NULL,
        started_at TIMESTAMPTZ DEFAULT now(),
        finished_at TIMESTAMPTZ,
        parameters JSONB DEFAULT '{}'::jsonb,
        territory_codes JSONB DEFAULT '[]'::jsonb,
        reference_period VARCHAR(50),
        records_received INTEGER DEFAULT 0,
        records_processed INTEGER DEFAULT 0,
        records_inserted INTEGER DEFAULT 0,
        records_updated INTEGER DEFAULT 0,
        records_ignored INTEGER DEFAULT 0,
        records_invalid INTEGER DEFAULT 0,
        bytes_downloaded BIGINT DEFAULT 0,
        error_details JSONB,
        checksum VARCHAR(64),
        version VARCHAR(50) DEFAULT '1.0.0'
    );

    CREATE TABLE IF NOT EXISTS ops.pipeline_task_runs (
        id SERIAL PRIMARY KEY,
        pipeline_run_id INTEGER REFERENCES ops.pipeline_runs(id),
        task_name VARCHAR(100) NOT NULL,
        status VARCHAR(30) NOT NULL,
        started_at TIMESTAMPTZ DEFAULT now(),
        finished_at TIMESTAMPTZ,
        records_processed INTEGER DEFAULT 0,
        records_output INTEGER DEFAULT 0,
        error_details JSONB,
        input_checksum VARCHAR(64),
        output_checksum VARCHAR(64)
    );

    CREATE TABLE IF NOT EXISTS ops.pipeline_checkpoints (
        id SERIAL PRIMARY KEY,
        pipeline_run_id INTEGER REFERENCES ops.pipeline_runs(id),
        task_name VARCHAR(100) NOT NULL,
        checkpoint_key VARCHAR(200) NOT NULL,
        checkpoint_data JSONB NOT NULL,
        created_at TIMESTAMPTZ DEFAULT now()
    );

    CREATE TABLE IF NOT EXISTS ops.reprocessing_runs (
        id SERIAL PRIMARY KEY,
        snapshot_id INTEGER REFERENCES bronze.raw_payloads(id),
        pipeline_code VARCHAR(100) NOT NULL,
        status VARCHAR(30) NOT NULL,
        dry_run BOOLEAN DEFAULT false,
        force BOOLEAN DEFAULT false,
        started_at TIMESTAMPTZ DEFAULT now(),
        finished_at TIMESTAMPTZ,
        differences JSONB,
        error_details JSONB,
        version VARCHAR(50)
    );

    CREATE TABLE IF NOT EXISTS ops.data_freshness (
        id SERIAL PRIMARY KEY,
        dataset_code VARCHAR(100) NOT NULL,
        territory_code VARCHAR(20) NOT NULL,
        state VARCHAR(30) NOT NULL,
        latest_period VARCHAR(50),
        latest_update TIMESTAMPTZ,
        observation_count INTEGER DEFAULT 0,
        policy JSONB DEFAULT '{}'::jsonb,
        checked_at TIMESTAMPTZ DEFAULT now(),
        UNIQUE(dataset_code, territory_code)
    );

    CREATE TABLE IF NOT EXISTS bronze.storage_objects (
        id SERIAL PRIMARY KEY,
        run_id INTEGER REFERENCES ops.pipeline_runs(id),
        bucket VARCHAR(200) NOT NULL,
        object_key VARCHAR(1000) NOT NULL,
        checksum VARCHAR(64) NOT NULL,
        size_bytes BIGINT NOT NULL,
        format VARCHAR(20) NOT NULL,
        version VARCHAR(50),
        created_at TIMESTAMPTZ DEFAULT now(),
        dataset VARCHAR(100),
        execution_id INTEGER,
        persistence_state VARCHAR(30) DEFAULT 'pending',
        UNIQUE(bucket, object_key)
    );

    CREATE TABLE IF NOT EXISTS silver.transformation_runs (
        id SERIAL PRIMARY KEY,
        pipeline_run_id INTEGER REFERENCES ops.pipeline_runs(id),
        bronze_snapshot_id INTEGER REFERENCES bronze.raw_payloads(id),
        dataset VARCHAR(100) NOT NULL,
        version VARCHAR(50) NOT NULL,
        object_key VARCHAR(1000),
        checksum VARCHAR(64),
        records_input INTEGER DEFAULT 0,
        records_output INTEGER DEFAULT 0,
        records_invalid INTEGER DEFAULT 0,
        started_at TIMESTAMPTZ DEFAULT now(),
        finished_at TIMESTAMPTZ,
        status VARCHAR(30) NOT NULL
    );

    CREATE TABLE IF NOT EXISTS gold.publications (
        id SERIAL PRIMARY KEY,
        dataset VARCHAR(100) NOT NULL,
        version VARCHAR(50) NOT NULL,
        object_key VARCHAR(1000),
        checksum VARCHAR(64),
        territory_codes JSONB DEFAULT '[]'::jsonb,
        reference_period VARCHAR(50),
        records_count INTEGER DEFAULT 0,
        published_at TIMESTAMPTZ DEFAULT now(),
        status VARCHAR(30) DEFAULT 'published',
        UNIQUE(dataset, version)
    );

    CREATE TABLE IF NOT EXISTS gold.derived_indicators (
        id SERIAL PRIMARY KEY,
        territory_code VARCHAR(20) REFERENCES silver.territories(code),
        indicator_code VARCHAR(100) NOT NULL,
        reference_period VARCHAR(50) NOT NULL,
        value NUMERIC,
        unit VARCHAR(50) NOT NULL,
        methodology TEXT,
        source_periods JSONB,
        generated_at TIMESTAMPTZ DEFAULT now(),
        version VARCHAR(50),
        UNIQUE(territory_code, indicator_code, reference_period)
    );

    CREATE TABLE IF NOT EXISTS catalog.indicator_dependencies (
        id SERIAL PRIMARY KEY,
        indicator_code VARCHAR(100) REFERENCES catalog.indicator_definitions(code),
        depends_on_indicator_code VARCHAR(100) REFERENCES catalog.indicator_definitions(code),
        dependency_type VARCHAR(50) NOT NULL,
        metadata JSONB DEFAULT '{}'::jsonb,
        UNIQUE(indicator_code, depends_on_indicator_code, dependency_type)
    );

    CREATE INDEX IF NOT EXISTS idx_pipeline_runs_code_status ON ops.pipeline_runs(pipeline_code, status);
    CREATE INDEX IF NOT EXISTS idx_pipeline_runs_checksum ON ops.pipeline_runs(checksum);
    CREATE INDEX IF NOT EXISTS idx_pipeline_task_runs_run_id ON ops.pipeline_task_runs(pipeline_run_id);
    CREATE INDEX IF NOT EXISTS idx_pipeline_checkpoints_run_task ON ops.pipeline_checkpoints(pipeline_run_id, task_name);
    CREATE INDEX IF NOT EXISTS idx_storage_objects_bucket_key ON bronze.storage_objects(bucket, object_key);
    CREATE INDEX IF NOT EXISTS idx_storage_objects_checksum ON bronze.storage_objects(checksum);
    CREATE INDEX IF NOT EXISTS idx_transformation_runs_pipeline ON silver.transformation_runs(pipeline_run_id);
    CREATE INDEX IF NOT EXISTS idx_derived_indicators_territory ON gold.derived_indicators(territory_code);
    CREATE INDEX IF NOT EXISTS idx_data_freshness_dataset ON ops.data_freshness(dataset_code);
    """)


def downgrade():
    for t in ["indicator_dependencies"]:
        op.execute(f"DROP TABLE IF EXISTS catalog.{t} CASCADE")
    for t in ["derived_indicators", "publications"]:
        op.execute(f"DROP TABLE IF EXISTS gold.{t} CASCADE")
    for t in ["transformation_runs"]:
        op.execute(f"DROP TABLE IF EXISTS silver.{t} CASCADE")
    for t in ["storage_objects"]:
        op.execute(f"DROP TABLE IF EXISTS bronze.{t} CASCADE")
    for t in ["data_freshness", "reprocessing_runs", "pipeline_checkpoints", "pipeline_task_runs", "pipeline_runs", "pipeline_definitions"]:
        op.execute(f"DROP TABLE IF EXISTS ops.{t} CASCADE")
    op.execute("DROP SCHEMA IF EXISTS gold CASCADE")