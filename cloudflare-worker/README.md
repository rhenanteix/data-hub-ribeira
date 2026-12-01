# Ribeira Data Hub - Cloudflare Edge Cache

Edge caching layer using Cloudflare Workers + D1 (SQLite) for sub-10ms global latency on read-heavy endpoints.

## Architecture

```
┌─────────────┐     Sync (cron)      ┌──────────────┐
│ PostgreSQL  │ ──────────────────►  │ Cloudflare   │
│ (Source)    │  Gold views → CSV    │ D1 (Edge)    │
└─────────────┘                      └──────────────┘
                                            │
                                            ▼
                                    ┌──────────────┐
                                    │ Workers      │
                                    │ (Global)     │
                                    └──────────────┘
```

## Setup

```bash
# 1. Install dependencies
cd cloudflare-worker
npm install

# 2. Create D1 database
npm run d1:create
# Update wrangler.toml with the returned database_id

# 3. Apply schema
npm run d1:migrate

# 4. Export from PostgreSQL (run on server)
docker exec data-hub-ribeira-api-1 uv run python3 /app/sync_to_d1.py

# 5. Convert CSV to SQL and import
for f in /tmp/d1_export/*.csv; do
  node scripts/csv-to-sql.js "$f" "$(basename "$f" .csv)" > /tmp/import.sql
  wrangler d1 execute ribeira-data --file=/tmp/import.sql
done

# 6. Deploy
npm run deploy
```

## Endpoints (Edge)

| Endpoint | Source | Latency |
|----------|--------|---------|
| `POST /v2/territory/resolve` | `municipality_codes` | ~5ms |
| `GET /v2/domain/summary/:code` | `territory_summary` + domain tables | ~10ms |
| `GET /v2/territory/coverage` | Domain summaries | ~5ms |
| `GET /v2/catalog/connectors` | Static | ~2ms |

## Sync Strategy

- **Frequency**: Hourly via GitHub Actions / Cron Trigger
- **Data**: Gold materialized views (pre-aggregated, wide format)
- **Size**: ~2MB total (fits easily in D1 10GB limit)

## What Stays in PostgreSQL

- Spatial/PostGIS queries (`ST_Distance`, `ST_Contains`)
- Complex analytical queries
- Write operations (ingestion, ETL)
- Full `silver.observations` time-series
- Territory geometries

## Worker Development

```bash
npm run dev
# Opens local preview at http://localhost:8787
```

## Costs

- **Workers**: Free tier 100k requests/day
- **D1**: Free tier 5GB storage, 25B row reads/month
- **Total**: ~$0/month for current scale