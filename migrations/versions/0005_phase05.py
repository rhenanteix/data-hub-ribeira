"""phase05 quality governance security
Revision ID: 0005
"""

from alembic import op

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("CREATE SCHEMA IF NOT EXISTS quality")
    op.execute("CREATE SCHEMA IF NOT EXISTS security")
    op.execute("CREATE SCHEMA IF NOT EXISTS governance")

    op.execute("""
    CREATE TABLE IF NOT EXISTS quality.data_contracts (
        id SERIAL PRIMARY KEY,
        name VARCHAR(200) UNIQUE NOT NULL,
        version VARCHAR(50) NOT NULL,
        description TEXT,
        schema JSONB NOT NULL,
        dataset_code VARCHAR(100),
        layer VARCHAR(20) CHECK (layer IN ('bronze', 'silver', 'gold')),
        enabled BOOLEAN DEFAULT true,
        created_at TIMESTAMPTZ DEFAULT now(),
        updated_at TIMESTAMPTZ DEFAULT now(),
        UNIQUE(name, version)
    );

    CREATE TABLE IF NOT EXISTS quality.validation_rules (
        id SERIAL PRIMARY KEY,
        contract_id INTEGER REFERENCES quality.data_contracts(id),
        rule_name VARCHAR(200) NOT NULL,
        rule_type VARCHAR(50) NOT NULL,
        column_name VARCHAR(100),
        parameters JSONB DEFAULT '{}'::jsonb,
        severity VARCHAR(20) DEFAULT 'error' CHECK (severity IN ('error', 'warning', 'info')),
        description TEXT,
        enabled BOOLEAN DEFAULT true,
        created_at TIMESTAMPTZ DEFAULT now(),
        UNIQUE(contract_id, rule_name)
    );

    CREATE TABLE IF NOT EXISTS quality.validation_results (
        id SERIAL PRIMARY KEY,
        contract_id INTEGER REFERENCES quality.data_contracts(id),
        pipeline_run_id INTEGER REFERENCES ops.pipeline_runs(id),
        dataset_code VARCHAR(100) NOT NULL,
        layer VARCHAR(20) NOT NULL,
        territory_codes JSONB DEFAULT '[]'::jsonb,
        reference_period VARCHAR(50),
        total_records INTEGER DEFAULT 0,
        passed_records INTEGER DEFAULT 0,
        failed_records INTEGER DEFAULT 0,
        warning_records INTEGER DEFAULT 0,
        results JSONB DEFAULT '[]'::jsonb,
        status VARCHAR(30) NOT NULL,
        validated_at TIMESTAMPTZ DEFAULT now(),
        execution_time_ms INTEGER
    );

    CREATE TABLE IF NOT EXISTS quality.data_quality_metrics (
        id SERIAL PRIMARY KEY,
        dataset_code VARCHAR(100) NOT NULL,
        territory_code VARCHAR(20),
        indicator_code VARCHAR(100),
        metric_name VARCHAR(100) NOT NULL,
        metric_value NUMERIC NOT NULL,
        threshold_value NUMERIC,
        threshold_type VARCHAR(20) CHECK (threshold_type IN ('min', 'max', 'range')),
        status VARCHAR(30) NOT NULL,
        reference_period VARCHAR(50),
        measured_at TIMESTAMPTZ DEFAULT now()
    );

    CREATE TABLE IF NOT EXISTS security.api_keys (
        id SERIAL PRIMARY KEY,
        key_hash VARCHAR(64) UNIQUE NOT NULL,
        key_prefix VARCHAR(12) NOT NULL,
        name VARCHAR(200) NOT NULL,
        description TEXT,
        scopes JSONB DEFAULT '[]'::jsonb,
        rate_limit_rpm INTEGER DEFAULT 60,
        rate_limit_rph INTEGER DEFAULT 1000,
        expires_at TIMESTAMPTZ,
        last_used_at TIMESTAMPTZ,
        created_at TIMESTAMPTZ DEFAULT now(),
        revoked_at TIMESTAMPTZ,
        is_active BOOLEAN DEFAULT true
    );

    CREATE TABLE IF NOT EXISTS security.api_key_usage (
        id SERIAL PRIMARY KEY,
        api_key_id INTEGER REFERENCES security.api_keys(id),
        endpoint VARCHAR(500) NOT NULL,
        method VARCHAR(10) NOT NULL,
        status_code INTEGER,
        response_time_ms INTEGER,
        ip_address INET,
        user_agent TEXT,
        requested_at TIMESTAMPTZ DEFAULT now()
    );

    CREATE TABLE IF NOT EXISTS security.rate_limit_buckets (
        id SERIAL PRIMARY KEY,
        identifier VARCHAR(200) NOT NULL,
        endpoint_pattern VARCHAR(500),
        requests_count INTEGER DEFAULT 0,
        window_start TIMESTAMPTZ DEFAULT now(),
        window_end TIMESTAMPTZ,
        limit_rpm INTEGER,
        limit_rph INTEGER,
        UNIQUE(identifier, endpoint_pattern, window_start)
    );

    CREATE TABLE IF NOT EXISTS security.jwt_keys (
        id SERIAL PRIMARY KEY,
        kid VARCHAR(100) UNIQUE NOT NULL,
        algorithm VARCHAR(50) NOT NULL DEFAULT 'RS256',
        public_key TEXT NOT NULL,
        private_key TEXT,
        is_active BOOLEAN DEFAULT true,
        created_at TIMESTAMPTZ DEFAULT now(),
        expires_at TIMESTAMPTZ,
        description TEXT
    );

    CREATE TABLE IF NOT EXISTS security.users (
        id SERIAL PRIMARY KEY,
        username VARCHAR(100) UNIQUE NOT NULL,
        email VARCHAR(300) UNIQUE NOT NULL,
        password_hash VARCHAR(200) NOT NULL,
        full_name VARCHAR(300),
        is_active BOOLEAN DEFAULT true,
        is_superuser BOOLEAN DEFAULT false,
        roles JSONB DEFAULT '[]'::jsonb,
        last_login TIMESTAMPTZ,
        created_at TIMESTAMPTZ DEFAULT now(),
        updated_at TIMESTAMPTZ DEFAULT now()
    );

    CREATE TABLE IF NOT EXISTS security.sessions (
        id SERIAL PRIMARY KEY,
        user_id INTEGER REFERENCES security.users(id),
        token_hash VARCHAR(64) UNIQUE NOT NULL,
        ip_address INET,
        user_agent TEXT,
        expires_at TIMESTAMPTZ NOT NULL,
        created_at TIMESTAMPTZ DEFAULT now(),
        revoked_at TIMESTAMPTZ
    );

    CREATE TABLE IF NOT EXISTS governance.audit_log (
        id BIGSERIAL PRIMARY KEY,
        event_type VARCHAR(100) NOT NULL,
        event_category VARCHAR(50) NOT NULL,
        actor_type VARCHAR(30) CHECK (actor_type IN ('user', 'api_key', 'system', 'service', 'anonymous')),
        actor_id VARCHAR(100),
        actor_name VARCHAR(300),
        resource_type VARCHAR(100),
        resource_id VARCHAR(100),
        action VARCHAR(100) NOT NULL,
        outcome VARCHAR(30) NOT NULL CHECK (outcome IN ('success', 'failure', 'partial')),
        details JSONB DEFAULT '{}'::jsonb,
        ip_address INET,
        user_agent TEXT,
        correlation_id VARCHAR(100),
        created_at TIMESTAMPTZ DEFAULT now()
    );

    CREATE TABLE IF NOT EXISTS governance.data_lineage (
        id SERIAL PRIMARY KEY,
        source_type VARCHAR(50) NOT NULL,
        source_id VARCHAR(200) NOT NULL,
        target_type VARCHAR(50) NOT NULL,
        target_id VARCHAR(200) NOT NULL,
        relationship_type VARCHAR(50) NOT NULL,
        transformation_description TEXT,
        pipeline_code VARCHAR(100) REFERENCES ops.pipeline_definitions(pipeline_code),
        pipeline_run_id INTEGER REFERENCES ops.pipeline_runs(id),
        metadata JSONB DEFAULT '{}'::jsonb,
        created_at TIMESTAMPTZ DEFAULT now(),
        UNIQUE(source_type, source_id, target_type, target_id, relationship_type)
    );

    CREATE TABLE IF NOT EXISTS governance.data_catalog_policies (
        id SERIAL PRIMARY KEY,
        dataset_code VARCHAR(100) NOT NULL,
        policy_type VARCHAR(50) NOT NULL,
        policy_config JSONB NOT NULL,
        applies_to_roles JSONB DEFAULT '[]'::jsonb,
        applies_to_scopes JSONB DEFAULT '[]'::jsonb,
        enabled BOOLEAN DEFAULT true,
        created_at TIMESTAMPTZ DEFAULT now(),
        updated_at TIMESTAMPTZ DEFAULT now(),
        UNIQUE(dataset_code, policy_type)
    );

    CREATE INDEX IF NOT EXISTS idx_validation_results_contract ON quality.validation_results(contract_id);
    CREATE INDEX IF NOT EXISTS idx_validation_results_run ON quality.validation_results(pipeline_run_id);
    CREATE INDEX IF NOT EXISTS idx_validation_results_dataset ON quality.validation_results(dataset_code, layer);
    CREATE INDEX IF NOT EXISTS idx_quality_metrics_dataset ON quality.data_quality_metrics(dataset_code, territory_code, indicator_code);
    CREATE INDEX IF NOT EXISTS idx_api_keys_hash ON security.api_keys(key_hash);
    CREATE INDEX IF NOT EXISTS idx_api_keys_prefix ON security.api_keys(key_prefix);
    CREATE INDEX IF NOT EXISTS idx_api_key_usage_key ON security.api_key_usage(api_key_id);
    CREATE INDEX IF NOT EXISTS idx_api_key_usage_time ON security.api_key_usage(requested_at);
    CREATE INDEX IF NOT EXISTS idx_rate_limit_buckets_identifier ON security.rate_limit_buckets(identifier);
    CREATE INDEX IF NOT EXISTS idx_jwt_keys_kid ON security.jwt_keys(kid);
    CREATE INDEX IF NOT EXISTS idx_users_username ON security.users(username);
    CREATE INDEX IF NOT EXISTS idx_users_email ON security.users(email);
    CREATE INDEX IF NOT EXISTS idx_sessions_user ON security.sessions(user_id);
    CREATE INDEX IF NOT EXISTS idx_sessions_token ON security.sessions(token_hash);
    CREATE INDEX IF NOT EXISTS idx_audit_log_event ON governance.audit_log(event_type, event_category);
    CREATE INDEX IF NOT EXISTS idx_audit_log_actor ON governance.audit_log(actor_type, actor_id);
    CREATE INDEX IF NOT EXISTS idx_audit_log_resource ON governance.audit_log(resource_type, resource_id);
    CREATE INDEX IF NOT EXISTS idx_audit_log_time ON governance.audit_log(created_at);
    CREATE INDEX IF NOT EXISTS idx_audit_log_correlation ON governance.audit_log(correlation_id);
    CREATE INDEX IF NOT EXISTS idx_lineage_source ON governance.data_lineage(source_type, source_id);
    CREATE INDEX IF NOT EXISTS idx_lineage_target ON governance.data_lineage(target_type, target_id);
    CREATE INDEX IF NOT EXISTS idx_lineage_pipeline ON governance.data_lineage(pipeline_code, pipeline_run_id);
    """)


def downgrade():
    for t in ["data_catalog_policies", "data_lineage", "audit_log"]:
        op.execute(f"DROP TABLE IF EXISTS governance.{t} CASCADE")
    for t in ["sessions", "users", "jwt_keys", "rate_limit_buckets", "api_key_usage", "api_keys"]:
        op.execute(f"DROP TABLE IF EXISTS security.{t} CASCADE")
    for t in ["data_quality_metrics", "validation_results", "validation_rules", "data_contracts"]:
        op.execute(f"DROP TABLE IF EXISTS quality.{t} CASCADE")
    op.execute("DROP SCHEMA IF EXISTS governance CASCADE")
    op.execute("DROP SCHEMA IF EXISTS security CASCADE")
    op.execute("DROP SCHEMA IF EXISTS quality CASCADE")