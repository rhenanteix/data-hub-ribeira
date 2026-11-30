"""phase06 access integration
Revision ID: 0006
"""

from alembic import op

revision = "0006"
down_revision = "0005"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("CREATE SCHEMA IF NOT EXISTS access")
    op.execute("CREATE SCHEMA IF NOT EXISTS integration")

    op.execute("""
    CREATE TABLE IF NOT EXISTS access.saved_queries (
        id SERIAL PRIMARY KEY,
        name VARCHAR(200) UNIQUE NOT NULL,
        description TEXT,
        sql_query TEXT NOT NULL,
        parameters JSONB DEFAULT '{}'::jsonb,
        tags JSONB DEFAULT '[]'::jsonb,
        is_public BOOLEAN DEFAULT false,
        owner_id VARCHAR(100),
        owner_type VARCHAR(30) CHECK (owner_type IN ('user', 'api_key', 'system')),
        created_at TIMESTAMPTZ DEFAULT now(),
        updated_at TIMESTAMPTZ DEFAULT now()
    );

    CREATE TABLE IF NOT EXISTS access.query_executions (
        id BIGSERIAL PRIMARY KEY,
        saved_query_id INTEGER REFERENCES access.saved_queries(id),
        sql_query TEXT NOT NULL,
        parameters JSONB DEFAULT '{}'::jsonb,
        actor_type VARCHAR(30) NOT NULL,
        actor_id VARCHAR(100) NOT NULL,
        actor_name VARCHAR(300),
        status VARCHAR(30) NOT NULL CHECK (status IN ('pending', 'running', 'success', 'failed', 'cancelled')),
        row_count INTEGER,
        bytes_returned BIGINT,
        execution_time_ms INTEGER,
        error_message TEXT,
        started_at TIMESTAMPTZ DEFAULT now(),
        finished_at TIMESTAMPTZ
    );

    CREATE TABLE IF NOT EXISTS access.exports (
        id SERIAL PRIMARY KEY,
        name VARCHAR(200) NOT NULL,
        description TEXT,
        query_id INTEGER REFERENCES access.saved_queries(id),
        format VARCHAR(20) NOT NULL CHECK (format IN ('csv', 'parquet', 'geojson', 'json')),
        compression VARCHAR(20) DEFAULT 'none' CHECK (compression IN ('none', 'gzip', 'snappy', 'zstd')),
        filter_params JSONB DEFAULT '{}'::jsonb,
        territory_codes JSONB DEFAULT '[]'::jsonb,
        indicator_codes JSONB DEFAULT '[]'::jsonb,
        period_start VARCHAR(50),
        period_end VARCHAR(50),
        storage_object_key VARCHAR(1000),
        file_size_bytes BIGINT,
        row_count INTEGER,
        status VARCHAR(30) DEFAULT 'pending' CHECK (status IN ('pending', 'generating', 'completed', 'failed')),
        requested_by_type VARCHAR(30) NOT NULL,
        requested_by_id VARCHAR(100) NOT NULL,
        expires_at TIMESTAMPTZ,
        created_at TIMESTAMPTZ DEFAULT now(),
        completed_at TIMESTAMPTZ
    );

    CREATE TABLE IF NOT EXISTS access.api_versions (
        id SERIAL PRIMARY KEY,
        version VARCHAR(20) UNIQUE NOT NULL,
        title VARCHAR(200) NOT NULL,
        description TEXT,
        openapi_spec JSONB,
        deprecated BOOLEAN DEFAULT false,
        sunset_date DATE,
        released_at TIMESTAMPTZ DEFAULT now(),
        created_at TIMESTAMPTZ DEFAULT now()
    );

    CREATE TABLE IF NOT EXISTS access.webhook_subscriptions (
        id SERIAL PRIMARY KEY,
        name VARCHAR(200) NOT NULL,
        url VARCHAR(1000) NOT NULL,
        events JSONB NOT NULL DEFAULT '[]'::jsonb,
        secret VARCHAR(200) NOT NULL,
        headers JSONB DEFAULT '{}'::jsonb,
        is_active BOOLEAN DEFAULT true,
        retry_policy JSONB DEFAULT '{"max_retries": 3, "retry_delay_seconds": 60, "exponential_backoff": true}'::jsonb,
        owner_type VARCHAR(30) NOT NULL,
        owner_id VARCHAR(100) NOT NULL,
        last_triggered_at TIMESTAMPTZ,
        failure_count INTEGER DEFAULT 0,
        created_at TIMESTAMPTZ DEFAULT now(),
        updated_at TIMESTAMPTZ DEFAULT now()
    );

    CREATE TABLE IF NOT EXISTS access.webhook_deliveries (
        id BIGSERIAL PRIMARY KEY,
        subscription_id INTEGER REFERENCES access.webhook_subscriptions(id),
        event_type VARCHAR(100) NOT NULL,
        payload JSONB NOT NULL,
        response_status INTEGER,
        response_body TEXT,
        attempt INTEGER DEFAULT 1,
        status VARCHAR(30) NOT NULL CHECK (status IN ('pending', 'delivered', 'failed', 'retrying')),
        error_message TEXT,
        delivered_at TIMESTAMPTZ,
        created_at TIMESTAMPTZ DEFAULT now()
    );

    CREATE TABLE IF NOT EXISTS integration.external_sources (
        id SERIAL PRIMARY KEY,
        code VARCHAR(50) UNIQUE NOT NULL,
        name VARCHAR(200) NOT NULL,
        base_url VARCHAR(500) NOT NULL,
        auth_type VARCHAR(30) CHECK (auth_type IN ('none', 'api_key', 'bearer', 'basic', 'oauth2')),
        auth_config JSONB DEFAULT '{}'::jsonb,
        rate_limit_rpm INTEGER DEFAULT 60,
        timeout_seconds INTEGER DEFAULT 30,
        is_active BOOLEAN DEFAULT true,
        metadata JSONB DEFAULT '{}'::jsonb,
        created_at TIMESTAMPTZ DEFAULT now(),
        updated_at TIMESTAMPTZ DEFAULT now()
    );

    CREATE TABLE IF NOT EXISTS integration.sync_jobs (
        id SERIAL PRIMARY KEY,
        name VARCHAR(200) NOT NULL,
        source_id INTEGER REFERENCES integration.external_sources(id),
        source_config JSONB NOT NULL DEFAULT '{}'::jsonb,
        target_schema VARCHAR(50) NOT NULL,
        target_table VARCHAR(100) NOT NULL,
        sync_mode VARCHAR(30) NOT NULL CHECK (sync_mode IN ('full', 'incremental', 'cdc')),
        schedule VARCHAR(100),
        last_sync_at TIMESTAMPTZ,
        last_sync_status VARCHAR(30),
        last_sync_rows INTEGER,
        last_sync_error TEXT,
        is_active BOOLEAN DEFAULT true,
        created_at TIMESTAMPTZ DEFAULT now(),
        updated_at TIMESTAMPTZ DEFAULT now()
    );

    CREATE TABLE IF NOT EXISTS integration.sync_runs (
        id BIGSERIAL PRIMARY KEY,
        sync_job_id INTEGER REFERENCES integration.sync_jobs(id),
        status VARCHAR(30) NOT NULL CHECK (status IN ('pending', 'running', 'success', 'failed', 'cancelled')),
        rows_read INTEGER DEFAULT 0,
        rows_written INTEGER DEFAULT 0,
        rows_updated INTEGER DEFAULT 0,
        rows_deleted INTEGER DEFAULT 0,
        bytes_transferred BIGINT DEFAULT 0,
        execution_time_ms INTEGER,
        error_message TEXT,
        started_at TIMESTAMPTZ DEFAULT now(),
        finished_at TIMESTAMPTZ
    );

    CREATE INDEX IF NOT EXISTS idx_saved_queries_owner ON access.saved_queries(owner_type, owner_id);
    CREATE INDEX IF NOT EXISTS idx_query_executions_query ON access.query_executions(saved_query_id);
    CREATE INDEX IF NOT EXISTS idx_query_executions_actor ON access.query_executions(actor_type, actor_id);
    CREATE INDEX IF NOT EXISTS idx_query_executions_time ON access.query_executions(started_at);
    CREATE INDEX IF NOT EXISTS idx_exports_query ON access.exports(query_id);
    CREATE INDEX IF NOT EXISTS idx_exports_requested_by ON access.exports(requested_by_type, requested_by_id);
    CREATE INDEX IF NOT EXISTS idx_exports_status ON access.exports(status);
    CREATE INDEX IF NOT EXISTS idx_webhook_subscriptions_owner ON access.webhook_subscriptions(owner_type, owner_id);
    CREATE INDEX IF NOT EXISTS idx_webhook_subscriptions_active ON access.webhook_subscriptions(is_active);
    CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_subscription ON access.webhook_deliveries(subscription_id);
    CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_status ON access.webhook_deliveries(status);
    CREATE INDEX IF NOT EXISTS idx_sync_jobs_source ON integration.sync_jobs(source_id);
    CREATE INDEX IF NOT EXISTS idx_sync_runs_job ON integration.sync_runs(sync_job_id);
    CREATE INDEX IF NOT EXISTS idx_sync_runs_status ON integration.sync_runs(status);
    """)


def downgrade():
    for t in ["sync_runs", "sync_jobs", "external_sources"]:
        op.execute(f"DROP TABLE IF EXISTS integration.{t} CASCADE")
    for t in ["webhook_deliveries", "webhook_subscriptions", "api_versions", "exports", "query_executions", "saved_queries"]:
        op.execute(f"DROP TABLE IF EXISTS access.{t} CASCADE")
    op.execute("DROP SCHEMA IF EXISTS integration CASCADE")
    op.execute("DROP SCHEMA IF EXISTS access CASCADE")