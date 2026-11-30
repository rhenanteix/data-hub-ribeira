"""initial
Revision ID: 0001
"""

from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade():
    for schema in ("catalog", "bronze", "silver", "ops"):
        op.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    op.execute("""
    CREATE TABLE catalog.data_sources (
        id SERIAL PRIMARY KEY,
        code VARCHAR(50) UNIQUE NOT NULL,
        name VARCHAR(200) NOT NULL,
        base_url VARCHAR(500) NOT NULL,
        metadata JSONB DEFAULT '{}'::jsonb
    );
    CREATE TABLE catalog.datasets (
        id SERIAL PRIMARY KEY,
        external_id VARCHAR(50) NOT NULL,
        source_id INTEGER REFERENCES catalog.data_sources(id),
        name VARCHAR(200) NOT NULL,
        metadata JSONB DEFAULT '{}'::jsonb,
        UNIQUE(source_id, external_id)
    );
    CREATE TABLE catalog.indicator_definitions (
        id SERIAL PRIMARY KEY,
        code VARCHAR(100) UNIQUE NOT NULL,
        dataset_id INTEGER REFERENCES catalog.datasets(id),
        external_variable VARCHAR(50) NOT NULL,
        unit VARCHAR(50) NOT NULL,
        frequency VARCHAR(50) NOT NULL,
        metadata JSONB DEFAULT '{}'::jsonb
    );
    CREATE TABLE ops.ingestion_runs (
        id SERIAL PRIMARY KEY,
        dataset_id INTEGER REFERENCES catalog.datasets(id),
        status VARCHAR(30) NOT NULL,
        started_at TIMESTAMPTZ DEFAULT now(),
        finished_at TIMESTAMPTZ,
        records_received INTEGER DEFAULT 0,
        records_inserted INTEGER DEFAULT 0,
        records_updated INTEGER DEFAULT 0,
        records_skipped INTEGER DEFAULT 0,
        records_invalid INTEGER DEFAULT 0,
        error_details JSONB
    );
    CREATE TABLE bronze.raw_payloads (
        id SERIAL PRIMARY KEY,
        run_id INTEGER REFERENCES ops.ingestion_runs(id),
        url VARCHAR(1000) NOT NULL,
        params JSONB DEFAULT '{}'::jsonb,
        content JSONB NOT NULL,
        collected_at TIMESTAMPTZ DEFAULT now(),
        checksum VARCHAR(64) NOT NULL
    );
    CREATE TABLE silver.territories (
        code VARCHAR(20) PRIMARY KEY,
        name VARCHAR(200) NOT NULL,
        uf VARCHAR(2) NOT NULL,
        level VARCHAR(50) NOT NULL,
        parent_code VARCHAR(20)
    );
    CREATE TABLE silver.observations (
        id SERIAL PRIMARY KEY,
        territory_code VARCHAR(20) REFERENCES silver.territories(code),
        indicator_code VARCHAR(100) REFERENCES catalog.indicator_definitions(code),
        reference_period VARCHAR(20) NOT NULL,
        dimensions JSONB DEFAULT '{}'::jsonb,
        value NUMERIC,
        raw_value VARCHAR(100),
        value_status VARCHAR(30) NOT NULL,
        unit VARCHAR(50) NOT NULL,
        snapshot_id INTEGER REFERENCES bronze.raw_payloads(id),
        run_id INTEGER REFERENCES ops.ingestion_runs(id),
        UNIQUE(territory_code, indicator_code, reference_period, dimensions)
    );
    CREATE TABLE silver.observation_revisions (
        id SERIAL PRIMARY KEY,
        observation_id INTEGER REFERENCES silver.observations(id),
        previous_value NUMERIC,
        previous_raw_value VARCHAR(100),
        revised_at TIMESTAMPTZ DEFAULT now(),
        run_id INTEGER REFERENCES ops.ingestion_runs(id)
    );
    """)


def downgrade():
    for t in ["observation_revisions", "observations", "territories"]:
        op.execute(f"DROP TABLE IF EXISTS silver.{t} CASCADE")
    for t in ["raw_payloads"]:
        op.execute(f"DROP TABLE IF EXISTS bronze.{t} CASCADE")
    for t in ["ingestion_runs"]:
        op.execute(f"DROP TABLE IF EXISTS ops.{t} CASCADE")
    for t in ["indicator_definitions", "datasets", "data_sources"]:
        op.execute(f"DROP TABLE IF EXISTS catalog.{t} CASCADE")
