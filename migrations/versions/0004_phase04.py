"""phase04 geospatial
Revision ID: 0004
"""

from alembic import op

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("CREATE EXTENSION IF NOT EXISTS postgis")
    op.execute("CREATE EXTENSION IF NOT EXISTS postgis_topology")

    op.execute("""
    CREATE TABLE IF NOT EXISTS silver.municipality_geometries (
        territory_code VARCHAR(20) PRIMARY KEY REFERENCES silver.territories(code),
        geometry GEOMETRY(MULTIPOLYGON, 4674) NOT NULL,
        geometry_simplified GEOMETRY(MULTIPOLYGON, 4674),
        area_km2 NUMERIC,
        centroid GEOMETRY(POINT, 4674),
        bbox GEOMETRY(POLYGON, 4674),
        source VARCHAR(50) DEFAULT 'ibge',
        source_year INTEGER,
        collected_at TIMESTAMPTZ DEFAULT now(),
        updated_at TIMESTAMPTZ DEFAULT now()
    );

    CREATE TABLE IF NOT EXISTS silver.regional_groups (
        id SERIAL PRIMARY KEY,
        code VARCHAR(20) UNIQUE NOT NULL,
        name VARCHAR(200) NOT NULL,
        level VARCHAR(50) NOT NULL,
        uf VARCHAR(2),
        geometry GEOMETRY(MULTIPOLYGON, 4674),
        member_codes JSONB DEFAULT '[]'::jsonb,
        parent_code VARCHAR(20),
        source VARCHAR(50) DEFAULT 'ibge',
        source_year INTEGER,
        collected_at TIMESTAMPTZ DEFAULT now()
    );

    CREATE TABLE IF NOT EXISTS silver.territory_adjacency (
        id SERIAL PRIMARY KEY,
        territory_code VARCHAR(20) REFERENCES silver.territories(code),
        neighbor_code VARCHAR(20) REFERENCES silver.territories(code),
        shared_border_length_km NUMERIC,
        adjacency_type VARCHAR(30) DEFAULT 'border',
        source VARCHAR(50) DEFAULT 'ibge',
        UNIQUE(territory_code, neighbor_code)
    );

    CREATE TABLE IF NOT EXISTS catalog.spatial_indicators (
        id SERIAL PRIMARY KEY,
        indicator_code VARCHAR(100) UNIQUE NOT NULL,
        name VARCHAR(200) NOT NULL,
        description TEXT,
        unit VARCHAR(50) NOT NULL,
        calculation_method TEXT,
        geometry_dependency BOOLEAN DEFAULT true,
        territory_levels JSONB DEFAULT '["municipality"]'::jsonb,
        metadata JSONB DEFAULT '{}'::jsonb,
        created_at TIMESTAMPTZ DEFAULT now()
    );

    CREATE TABLE IF NOT EXISTS gold.spatial_indicators (
        id SERIAL PRIMARY KEY,
        territory_code VARCHAR(20) REFERENCES silver.territories(code),
        indicator_code VARCHAR(100) REFERENCES catalog.spatial_indicators(indicator_code),
        reference_period VARCHAR(50) NOT NULL,
        value NUMERIC,
        geometry GEOMETRY(GEOMETRY, 4674),
        methodology TEXT,
        source_periods JSONB,
        generated_at TIMESTAMPTZ DEFAULT now(),
        version VARCHAR(50),
        UNIQUE(territory_code, indicator_code, reference_period)
    );

    CREATE INDEX IF NOT EXISTS idx_municipality_geometries_geom ON silver.municipality_geometries USING GIST (geometry);
    CREATE INDEX IF NOT EXISTS idx_municipality_geometries_simplified ON silver.municipality_geometries USING GIST (geometry_simplified);
    CREATE INDEX IF NOT EXISTS idx_regional_groups_geom ON silver.regional_groups USING GIST (geometry);
    CREATE INDEX IF NOT EXISTS idx_regional_groups_level ON silver.regional_groups (level);
    CREATE INDEX IF NOT EXISTS idx_regional_groups_uf ON silver.regional_groups (uf);
    CREATE INDEX IF NOT EXISTS idx_territory_adjacency_territory ON silver.territory_adjacency (territory_code);
    CREATE INDEX IF NOT EXISTS idx_territory_adjacency_neighbor ON silver.territory_adjacency (neighbor_code);
    CREATE INDEX IF NOT EXISTS idx_spatial_indicators_territory ON gold.spatial_indicators (territory_code);
    CREATE INDEX IF NOT EXISTS idx_spatial_indicators_code ON gold.spatial_indicators (indicator_code);
    """)


def downgrade():
    for t in ["spatial_indicators"]:
        op.execute(f"DROP TABLE IF EXISTS gold.{t} CASCADE")
    for t in ["spatial_indicators"]:
        op.execute(f"DROP TABLE IF EXISTS catalog.{t} CASCADE")
    for t in ["territory_adjacency", "regional_groups", "municipality_geometries"]:
        op.execute(f"DROP TABLE IF EXISTS silver.{t} CASCADE")
    op.execute("DROP EXTENSION IF EXISTS postgis_topology CASCADE")
    op.execute("DROP EXTENSION IF EXISTS postgis CASCADE")