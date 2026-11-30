"""phase07 data expansion multidomain intelligence
Revision ID: 0007
"""

from alembic import op

revision = "0007"
down_revision = "0006"
branch_labels = None
depends_on = None


def upgrade():
    # Create schemas
    op.execute("CREATE SCHEMA IF NOT EXISTS catalog")
    op.execute("CREATE SCHEMA IF NOT EXISTS domain")
    op.execute("CREATE SCHEMA IF NOT EXISTS territory")

    # Drop legacy catalog tables if they exist (from old migrations)
    op.execute("DROP TABLE IF EXISTS catalog.spatial_indicators CASCADE")
    op.execute("DROP TABLE IF EXISTS catalog.indicator_dependencies CASCADE")
    op.execute("DROP TABLE IF EXISTS catalog.dataset_variables CASCADE")
    op.execute("DROP TABLE IF EXISTS catalog.dataset_resources CASCADE")
    op.execute("DROP TABLE IF EXISTS catalog.indicator_definitions CASCADE")
    op.execute("DROP TABLE IF EXISTS catalog.datasets CASCADE")
    op.execute("DROP TABLE IF EXISTS catalog.data_sources CASCADE")

    # Core catalog tables (in dependency order)
    op.execute("""
    CREATE TABLE IF NOT EXISTS catalog.connectors (
        id SERIAL PRIMARY KEY,
        connector_id VARCHAR(100) UNIQUE NOT NULL,
        name VARCHAR(200) NOT NULL,
        source VARCHAR(100) NOT NULL,
        kind VARCHAR(50) NOT NULL,
        base_url VARCHAR(500),
        auth_type VARCHAR(30) CHECK (auth_type IN ('none', 'api_key', 'bearer', 'basic', 'oauth2')),
        auth_config JSONB DEFAULT '{}'::jsonb,
        supported_datasets JSONB DEFAULT '[]'::jsonb,
        discovery_strategy JSONB DEFAULT '{}'::jsonb,
        download_strategy JSONB DEFAULT '{}'::jsonb,
        parsing_strategy JSONB DEFAULT '{}'::jsonb,
        transformation_strategy JSONB DEFAULT '{}'::jsonb,
        validation_strategy JSONB DEFAULT '{}'::jsonb,
        publication_strategy JSONB DEFAULT '{}'::jsonb,
        rate_limit_rpm INTEGER DEFAULT 60,
        timeout_seconds INTEGER DEFAULT 30,
        retry_policy JSONB DEFAULT '{"max_retries": 3, "retry_delay_seconds": 60, "exponential_backoff": true}'::jsonb,
        license VARCHAR(200),
        health_status VARCHAR(30) DEFAULT 'unknown' CHECK (health_status IN ('healthy', 'degraded', 'unhealthy', 'unknown')),
        last_health_check TIMESTAMPTZ,
        metadata JSONB DEFAULT '{}'::jsonb,
        is_active BOOLEAN DEFAULT true,
        created_at TIMESTAMPTZ DEFAULT now(),
        updated_at TIMESTAMPTZ DEFAULT now()
    );
    """)

    op.execute("""
    CREATE TABLE IF NOT EXISTS catalog.datasets (
        id SERIAL PRIMARY KEY,
        connector_id INTEGER REFERENCES catalog.connectors(id),
        external_id VARCHAR(200) NOT NULL,
        name VARCHAR(300) NOT NULL,
        description TEXT,
        category VARCHAR(100),
        subcategory VARCHAR(100),
        format VARCHAR(50),
        compression VARCHAR(50),
        encoding VARCHAR(50),
        schema_definition JSONB,
        schema_version VARCHAR(50),
        period_type VARCHAR(30) CHECK (period_type IN ('year', 'month', 'quarter', 'day', 'static')),
        available_periods JSONB DEFAULT '[]'::jsonb,
        territorial_level VARCHAR(50),
        territorial_codes JSONB DEFAULT '[]'::jsonb,
        variables JSONB DEFAULT '[]'::jsonb,
        size_bytes BIGINT,
        checksum_sha256 VARCHAR(64),
        download_url VARCHAR(1000),
        access_type VARCHAR(30) CHECK (access_type IN ('open', 'restricted', 'authenticated')),
        license VARCHAR(200),
        update_frequency VARCHAR(50),
        last_updated_at TIMESTAMPTZ,
        discovered_at TIMESTAMPTZ DEFAULT now(),
        metadata JSONB DEFAULT '{}'::jsonb,
        is_active BOOLEAN DEFAULT true,
        UNIQUE (connector_id, external_id)
    );
    """)

    op.execute("""
    CREATE TABLE IF NOT EXISTS catalog.dataset_resources (
        id SERIAL PRIMARY KEY,
        dataset_id INTEGER REFERENCES catalog.datasets(id),
        resource_id VARCHAR(200) NOT NULL,
        name VARCHAR(300) NOT NULL,
        format VARCHAR(50),
        size_bytes BIGINT,
        checksum_sha256 VARCHAR(64),
        download_url VARCHAR(1000),
        path_in_archive VARCHAR(500),
        period VARCHAR(50),
        variables JSONB DEFAULT '[]'::jsonb,
        schema_definition JSONB,
        metadata JSONB DEFAULT '{}'::jsonb,
        discovered_at TIMESTAMPTZ DEFAULT now(),
        is_active BOOLEAN DEFAULT true,
        UNIQUE (dataset_id, resource_id)
    );
    """)

    op.execute("""
    CREATE TABLE IF NOT EXISTS catalog.schema_evolution (
        id SERIAL PRIMARY KEY,
        dataset_id INTEGER REFERENCES catalog.datasets(id),
        from_version VARCHAR(50),
        to_version VARCHAR(50) NOT NULL,
        changes JSONB NOT NULL,
        added_columns JSONB DEFAULT '[]'::jsonb,
        removed_columns JSONB DEFAULT '[]'::jsonb,
        renamed_columns JSONB DEFAULT '{}'::jsonb,
        type_changes JSONB DEFAULT '[]'::jsonb,
        unit_changes JSONB DEFAULT '[]'::jsonb,
        is_compatible BOOLEAN DEFAULT true,
        migration_sql TEXT,
        applied_at TIMESTAMPTZ DEFAULT now(),
        metadata JSONB DEFAULT '{}'::jsonb
    );
    """)

    op.execute("""
    CREATE TABLE IF NOT EXISTS catalog.quarantine (
        id BIGSERIAL PRIMARY KEY,
        dataset_id INTEGER REFERENCES catalog.datasets(id),
        resource_id INTEGER REFERENCES catalog.dataset_resources(id),
        reason VARCHAR(200) NOT NULL,
        details JSONB,
        original_data BYTEA,
        original_checksum VARCHAR(64),
        detected_at TIMESTAMPTZ DEFAULT now(),
        resolved_at TIMESTAMPTZ,
        resolved_by VARCHAR(100),
        resolution VARCHAR(50) CHECK (resolution IN ('fixed', 'ignored', 'rejected', 'pending')),
        metadata JSONB DEFAULT '{}'::jsonb
    );
    """)

    op.execute("""
    CREATE TABLE IF NOT EXISTS catalog.processing_checkpoints (
        id SERIAL PRIMARY KEY,
        resource_id INTEGER REFERENCES catalog.dataset_resources(id),
        dataset_id INTEGER REFERENCES catalog.datasets(id),
        processed_bytes BIGINT DEFAULT 0,
        total_bytes BIGINT DEFAULT 0,
        processed_rows BIGINT DEFAULT 0,
        current_file VARCHAR(500),
        batch_number INTEGER DEFAULT 0,
        metadata JSONB DEFAULT '{}'::jsonb,
        last_updated TIMESTAMPTZ DEFAULT now(),
        UNIQUE (resource_id)
    );
    """)

    # Territory tables
    op.execute("""
    CREATE TABLE IF NOT EXISTS territory.resolver_cache (
        id SERIAL PRIMARY KEY,
        input_type VARCHAR(30) NOT NULL,
        input_value VARCHAR(300) NOT NULL,
        resolved_code VARCHAR(7),
        resolved_name VARCHAR(300),
        resolved_uf VARCHAR(2),
        resolution_type VARCHAR(30) CHECK (resolution_type IN ('exact', 'fuzzy', 'coordinate', 'institutional', 'failed')),
        confidence FLOAT DEFAULT 1.0,
        alternatives JSONB DEFAULT '[]'::jsonb,
        metadata JSONB DEFAULT '{}'::jsonb,
        created_at TIMESTAMPTZ DEFAULT now(),
        UNIQUE (input_type, input_value)
    );
    """)

    op.execute("""
    CREATE TABLE IF NOT EXISTS territory.municipality_codes (
        id SERIAL PRIMARY KEY,
        code_ibge7 VARCHAR(7) UNIQUE NOT NULL,
        code_ibge6 VARCHAR(6) UNIQUE NOT NULL,
        name VARCHAR(300) NOT NULL,
        uf VARCHAR(2) NOT NULL,
        latitude FLOAT,
        longitude FLOAT,
        code_siafi VARCHAR(10),
        code_siconfi VARCHAR(10),
        code_rais VARCHAR(10),
        code_caged VARCHAR(10),
        code_inep VARCHAR(10),
        code_turismo VARCHAR(10),
        population INTEGER,
        area_km2 FLOAT,
        is_active BOOLEAN DEFAULT true,
        valid_from DATE,
        valid_to DATE,
        metadata JSONB DEFAULT '{}'::jsonb,
        created_at TIMESTAMPTZ DEFAULT now(),
        updated_at TIMESTAMPTZ DEFAULT now()
    );
    """)

    op.execute("""
    CREATE TABLE IF NOT EXISTS territory.territory_hierarchy (
        id SERIAL PRIMARY KEY,
        code VARCHAR(20) NOT NULL,
        name VARCHAR(300) NOT NULL,
        level VARCHAR(30) NOT NULL,
        parent_code VARCHAR(20),
        uf VARCHAR(2),
        geometry GEOMETRY(MULTIPOLYGON, 4674),
        metadata JSONB DEFAULT '{}'::jsonb,
        created_at TIMESTAMPTZ DEFAULT now(),
        UNIQUE (code, level)
    );
    """)

    # Domain tables
    op.execute("""
    CREATE TABLE IF NOT EXISTS domain.education_inep (
        id BIGSERIAL PRIMARY KEY,
        municipality_code VARCHAR(7) NOT NULL,
        year INTEGER NOT NULL,
        indicator_code VARCHAR(50) NOT NULL,
        indicator_name VARCHAR(300),
        value NUMERIC,
        unit VARCHAR(50),
        source_dataset VARCHAR(100),
        source_period VARCHAR(50),
        metadata JSONB DEFAULT '{}'::jsonb,
        ingested_at TIMESTAMPTZ DEFAULT now(),
        UNIQUE (municipality_code, year, indicator_code)
    );
    """)

    op.execute("""
    CREATE TABLE IF NOT EXISTS domain.employment_caged (
        id BIGSERIAL PRIMARY KEY,
        municipality_code VARCHAR(7) NOT NULL,
        year INTEGER NOT NULL,
        month INTEGER NOT NULL,
        indicator_code VARCHAR(50) NOT NULL,
        indicator_name VARCHAR(300),
        value NUMERIC,
        unit VARCHAR(50),
        category VARCHAR(100),
        subcategory VARCHAR(100),
        source_dataset VARCHAR(100),
        source_period VARCHAR(50),
        metadata JSONB DEFAULT '{}'::jsonb,
        ingested_at TIMESTAMPTZ DEFAULT now(),
        UNIQUE (municipality_code, year, month, indicator_code, category, subcategory)
    );
    """)

    op.execute("""
    CREATE TABLE IF NOT EXISTS domain.labor_rais (
        id BIGSERIAL PRIMARY KEY,
        municipality_code VARCHAR(7) NOT NULL,
        year INTEGER NOT NULL,
        indicator_code VARCHAR(50) NOT NULL,
        indicator_name VARCHAR(300),
        value NUMERIC,
        unit VARCHAR(50),
        category VARCHAR(100),
        subcategory VARCHAR(100),
        source_dataset VARCHAR(100),
        source_period VARCHAR(50),
        metadata JSONB DEFAULT '{}'::jsonb,
        ingested_at TIMESTAMPTZ DEFAULT now(),
        UNIQUE (municipality_code, year, indicator_code, category, subcategory)
    );
    """)

    op.execute("""
    CREATE TABLE IF NOT EXISTS domain.finance_siconfi (
        id BIGSERIAL PRIMARY KEY,
        municipality_code VARCHAR(7) NOT NULL,
        year INTEGER NOT NULL,
        period INTEGER NOT NULL,
        indicator_code VARCHAR(50) NOT NULL,
        indicator_name VARCHAR(300),
        value NUMERIC,
        unit VARCHAR(50),
        account_code VARCHAR(50),
        account_name VARCHAR(300),
        source_dataset VARCHAR(100),
        source_period VARCHAR(50),
        metadata JSONB DEFAULT '{}'::jsonb,
        ingested_at TIMESTAMPTZ DEFAULT now(),
        UNIQUE (municipality_code, year, period, indicator_code, account_code)
    );
    """)

    op.execute("""
    CREATE TABLE IF NOT EXISTS domain.weather_inmet (
        id BIGSERIAL PRIMARY KEY,
        municipality_code VARCHAR(7) NOT NULL,
        station_code VARCHAR(20),
        year INTEGER NOT NULL,
        month INTEGER NOT NULL,
        day INTEGER,
        indicator_code VARCHAR(50) NOT NULL,
        indicator_name VARCHAR(300),
        value NUMERIC,
        unit VARCHAR(50),
        source_dataset VARCHAR(100),
        source_period VARCHAR(50),
        metadata JSONB DEFAULT '{}'::jsonb,
        ingested_at TIMESTAMPTZ DEFAULT now(),
        UNIQUE (municipality_code, year, month, day, indicator_code, station_code)
    );
    """)

    op.execute("""
    CREATE TABLE IF NOT EXISTS domain.tourism_turismo (
        id BIGSERIAL PRIMARY KEY,
        municipality_code VARCHAR(7) NOT NULL,
        year INTEGER NOT NULL,
        indicator_code VARCHAR(50) NOT NULL,
        indicator_name VARCHAR(300),
        value NUMERIC,
        unit VARCHAR(50),
        category VARCHAR(100),
        subcategory VARCHAR(100),
        source_dataset VARCHAR(100),
        source_period VARCHAR(50),
        metadata JSONB DEFAULT '{}'::jsonb,
        ingested_at TIMESTAMPTZ DEFAULT now(),
        UNIQUE (municipality_code, year, indicator_code, category, subcategory)
    );
    """)

    # Indexes
    op.execute("CREATE INDEX IF NOT EXISTS idx_connectors_source ON catalog.connectors(source)")
    op.execute("CREATE INDEX IF NOT EXISTS idx_connectors_health ON catalog.connectors(health_status)")
    op.execute("CREATE INDEX IF NOT EXISTS idx_datasets_connector ON catalog.datasets(connector_id)")
    op.execute("CREATE INDEX IF NOT EXISTS idx_datasets_category ON catalog.datasets(category, subcategory)")
    op.execute("CREATE INDEX IF NOT EXISTS idx_datasets_period_type ON catalog.datasets(period_type)")
    op.execute("CREATE INDEX IF NOT EXISTS idx_dataset_resources_dataset ON catalog.dataset_resources(dataset_id)")
    op.execute("CREATE INDEX IF NOT EXISTS idx_dataset_resources_period ON catalog.dataset_resources(period)")
    op.execute("CREATE INDEX IF NOT EXISTS idx_schema_evolution_dataset ON catalog.schema_evolution(dataset_id)")
    op.execute("CREATE INDEX IF NOT EXISTS idx_quarantine_dataset ON catalog.quarantine(dataset_id)")
    op.execute("CREATE INDEX IF NOT EXISTS idx_resolver_cache_input ON territory.resolver_cache(input_type, input_value)")
    op.execute("CREATE INDEX IF NOT EXISTS idx_municipality_codes_uf ON territory.municipality_codes(uf)")
    op.execute("CREATE INDEX IF NOT EXISTS idx_municipality_codes_name ON territory.municipality_codes(name)")
    op.execute("CREATE INDEX IF NOT EXISTS idx_territory_hierarchy_level ON territory.territory_hierarchy(level)")
    op.execute("CREATE INDEX IF NOT EXISTS idx_territory_hierarchy_parent ON territory.territory_hierarchy(parent_code)")
    op.execute("CREATE INDEX IF NOT EXISTS idx_education_inep_muni_year ON domain.education_inep(municipality_code, year)")
    op.execute("CREATE INDEX IF NOT EXISTS idx_employment_caged_muni_year_month ON domain.employment_caged(municipality_code, year, month)")
    op.execute("CREATE INDEX IF NOT EXISTS idx_labor_rais_muni_year ON domain.labor_rais(municipality_code, year)")
    op.execute("CREATE INDEX IF NOT EXISTS idx_finance_siconfi_muni_year ON domain.finance_siconfi(municipality_code, year)")
    op.execute("CREATE INDEX IF NOT EXISTS idx_weather_inmet_muni_date ON domain.weather_inmet(municipality_code, year, month, day)")
    op.execute("CREATE INDEX IF NOT EXISTS idx_tourism_turismo_muni_year ON domain.tourism_turismo(municipality_code, year)")


def downgrade():
    for t in ["tourism_turismo", "weather_inmet", "finance_siconfi", "labor_rais", "employment_caged", "education_inep"]:
        op.execute(f"DROP TABLE IF EXISTS domain.{t} CASCADE")
    for t in ["territory_hierarchy", "municipality_codes", "resolver_cache"]:
        op.execute(f"DROP TABLE IF EXISTS territory.{t} CASCADE")
    for t in ["processing_checkpoints", "quarantine", "schema_evolution", "dataset_resources", "datasets", "connectors"]:
        op.execute(f"DROP TABLE IF EXISTS catalog.{t} CASCADE")
    # Recreate legacy tables if needed
    op.execute("DROP SCHEMA IF EXISTS territory CASCADE")
    op.execute("DROP SCHEMA IF EXISTS domain CASCADE")
    op.execute("DROP SCHEMA IF EXISTS catalog CASCADE")