"""phase02 connectors
Revision ID: 0002
"""

from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("""
    CREATE TABLE IF NOT EXISTS catalog.dataset_resources (
        id SERIAL PRIMARY KEY,
        dataset_id INTEGER REFERENCES catalog.datasets(id),
        url VARCHAR(1000) NOT NULL,
        format VARCHAR(20) NOT NULL,
        checksum VARCHAR(64),
        license VARCHAR(200),
        reference_date DATE,
        metadata JSONB DEFAULT '{}'::jsonb,
        UNIQUE(dataset_id, url)
    );
    CREATE TABLE IF NOT EXISTS catalog.dataset_variables (
        id SERIAL PRIMARY KEY,
        dataset_id INTEGER REFERENCES catalog.datasets(id),
        code VARCHAR(50) NOT NULL,
        name VARCHAR(200) NOT NULL,
        unit VARCHAR(50) NOT NULL,
        metadata JSONB DEFAULT '{}'::jsonb,
        UNIQUE(dataset_id, code)
    );
    CREATE TABLE IF NOT EXISTS bronze.raw_files (
        id SERIAL PRIMARY KEY,
        run_id INTEGER REFERENCES ops.ingestion_runs(id),
        url VARCHAR(1000) NOT NULL,
        checksum VARCHAR(64) NOT NULL,
        storage_path VARCHAR(500) NOT NULL,
        size_bytes BIGINT NOT NULL,
        collected_at TIMESTAMPTZ DEFAULT now()
    );
    CREATE TABLE IF NOT EXISTS silver.tourism_providers (
        id SERIAL PRIMARY KEY,
        provider_key VARCHAR(200) NOT NULL,
        name VARCHAR(300),
        category VARCHAR(100) NOT NULL,
        municipality_code VARCHAR(20) REFERENCES silver.territories(code),
        status VARCHAR(50),
        reference_date DATE,
        run_id INTEGER REFERENCES ops.ingestion_runs(id),
        UNIQUE(provider_key, category)
    );
    CREATE TABLE IF NOT EXISTS ops.ingestion_errors (
        id SERIAL PRIMARY KEY,
        run_id INTEGER REFERENCES ops.ingestion_runs(id),
        message TEXT NOT NULL,
        payload JSONB,
        created_at TIMESTAMPTZ DEFAULT now()
    );
    """)


def downgrade():
    for t in ["ingestion_errors"]:
        op.execute(f"DROP TABLE IF EXISTS ops.{t} CASCADE")
    for t in ["tourism_providers"]:
        op.execute(f"DROP TABLE IF EXISTS silver.{t} CASCADE")
    for t in ["raw_files"]:
        op.execute(f"DROP TABLE IF EXISTS bronze.{t} CASCADE")
    for t in ["dataset_variables", "dataset_resources"]:
        op.execute(f"DROP TABLE IF EXISTS catalog.{t} CASCADE")
