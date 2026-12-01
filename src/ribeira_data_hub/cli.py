import asyncio
import json

import typer

app = typer.Typer()


@app.command()
def ingest_municipalities(state: int = typer.Option(35, "--state")):
    async def run():
        from .connectors.ibge import IBGEConnector

        c = IBGEConnector()
        data, url, _ = await c.municipalities_by_state(state)
        typer.echo(f"received {len(data)} municipalities from {url}")

    asyncio.run(run())


@app.command()
def ingest_population(
    municipalities: str = typer.Option(..., "--municipalities"),
    period: str = typer.Option("latest", "--period"),
):
    async def run():
        from .connectors.ibge import IBGEConnector

        c = IBGEConnector()
        codes = municipalities.split(",")
        current_period = period
        if period == "latest":
            periods, _, _ = await c.aggregates_periods()
            current_period = str(periods[-1]) if isinstance(periods, list) else period
        data, url, params = await c.aggregates_values(current_period, codes)
        typer.echo(f"received data for period {current_period}")

    asyncio.run(run())


@app.command("sources")
def sources_list():
    typer.echo("ibge_localidades, ibge_agregados, cadastur, csv_importer")


@app.command("datasets")
def datasets_list():
    from .catalog.datasets import DATASETS

    for d in DATASETS:
        typer.echo(f"{d['code']} ({d['external_id']})")


@app.command("ingest")
def ingest_indicator(
    code: str = typer.Option(..., "--code"),
    municipalities: str = typer.Option(..., "--municipalities"),
    period: str = typer.Option("latest", "--period"),
):
    typer.echo(f"ingest {code} for {municipalities} period={period}")


@app.command("ingest_cadastur")
def ingest_cadastur(
    category: str = typer.Option(..., "--category"), state: str = typer.Option("SP", "--state")
):
    typer.echo(f"ingest cadastur category={category} state={state}")


@app.command("ingest_pilot")
def ingest_pilot():
    typer.echo("pilot: Registro, Eldorado")


pipeline_app = typer.Typer()
app.add_typer(pipeline_app, name="pipelines")


@pipeline_app.command("list")
def pipelines_list():
    from .pipelines.registry import get_pipeline_registry

    registry = get_pipeline_registry()
    for p in registry.list_all():
        status = "enabled" if p.enabled else "disabled"
        schedule = p.schedule or "manual"
        typer.echo(f"{p.pipeline_code} | {p.name} | {status} | schedule: {schedule}")


@pipeline_app.command("run")
def pipelines_run(
    code: str = typer.Option(..., "--code"),
    municipalities: str | None = typer.Option(None, "--municipalities"),
    period: str | None = typer.Option(None, "--period"),
    parameters: str | None = typer.Option(None, "--parameters"),
):
    async def run():
        from .pipelines.bronze import bronze_pipeline
        from .pipelines.gold import gold_pipeline
        from .pipelines.registry import get_pipeline_registry
        from .pipelines.schemas import PipelineStatus
        from .pipelines.silver import silver_pipeline

        registry = get_pipeline_registry()
        config = registry.get_enabled(code)

        territory_codes = municipalities.split(",") if municipalities else config.territory_scope

        params = json.loads(parameters) if parameters else {}

        typer.echo(f"Running pipeline {code} for territories: {territory_codes}")

        if code in ("ibge-localities", "ibge-demography", "ibge-economy", "cadastur-ingestion", "ibge-geospatial"):
            bronze_run = await bronze_pipeline.execute(
                pipeline_code=code,
                territory_codes=territory_codes,
                reference_period=period,
                parameters=params,
                layer="bronze",
            )
            typer.echo(f"Bronze: {bronze_run.status.value} (records: {bronze_run.records_received})")

            if bronze_run.status in (PipelineStatus.SUCCESS, PipelineStatus.PARTIAL_SUCCESS):
                silver_params = dict(params)
                silver_params['bronze_snapshot_id'] = bronze_run.bronze_snapshot_id
                silver_run = await silver_pipeline.execute(
                    pipeline_code=code,
                    territory_codes=territory_codes,
                    reference_period=period,
                    parameters=silver_params,
                    layer="silver",
                )
                typer.echo(f"Silver: {silver_run.status.value} (inserted: {silver_run.records_inserted}, updated: {silver_run.records_updated})")
        elif code == "gold-consolidation":
            gold_run = await gold_pipeline.execute(
                pipeline_code=code,
                territory_codes=territory_codes,
                reference_period=period,
                parameters=params,
                layer="gold",
            )
            typer.echo(f"Gold: {gold_run.status.value} (inserted: {gold_run.records_inserted})")
        else:
            typer.echo(f"Unknown pipeline: {code}")
            raise typer.Exit(1)

    asyncio.run(run())


@pipeline_app.command("history")
def pipelines_history(
    limit: int = typer.Option(20, "--limit"),
    pipeline_code: str | None = typer.Option(None, "--code"),
):
    async def run():
        from .monitoring.execution import get_execution_history

        runs = await get_execution_history(pipeline_code=pipeline_code, limit=limit)
        for r in runs:
            typer.echo(f"{r['id']} | {r['pipeline_code']} | {r['status']} | {r['started_at']} | rec: {r['records_received']}")

    asyncio.run(run())


@pipeline_app.command("status")
def pipelines_status(run_id: int = typer.Option(..., "--run-id")):
    async def run():
        from .monitoring.execution import get_pipeline_run_details

        details = await get_pipeline_run_details(run_id)
        if not details:
            typer.echo(f"Run not found: {run_id}")
            raise typer.Exit(1)
        typer.echo(json.dumps(details, indent=2, default=str))

    asyncio.run(run())


@pipeline_app.command("backfill")
def pipelines_backfill(
    indicator: str = typer.Option(..., "--indicator"),
    municipalities: str = typer.Option(..., "--municipalities"),
    start: int = typer.Option(..., "--start"),
    end: int = typer.Option(..., "--end"),
    source: str = typer.Option("ibge", "--source"),
    batch_size: int = typer.Option(5, "--batch-size"),
):
    async def run():
        from .orchestration.flows import historical_backfill_flow

        municipality_codes = municipalities.split(",")
        typer.echo(f"Starting backfill: {source}/{indicator} for {municipality_codes} from {start} to {end}")

        result = await historical_backfill_flow(
            source=source,
            indicator=indicator,
            municipalities=municipality_codes,
            start_period=str(start),
            end_period=str(end),
            batch_size=batch_size,
        )
        typer.echo(f"Completed: {len(result['completed'])}, Failed: {len(result['failed'])}")

    asyncio.run(run())


@pipeline_app.command("reprocess")
def pipelines_reprocess(
    snapshot_id: int = typer.Option(..., "--snapshot-id"),
    dry_run: bool = typer.Option(False, "--dry-run"),
    force: bool = typer.Option(False, "--force"),
):
    async def run():
        from .orchestration.flows import snapshot_reprocessing_flow

        typer.echo(f"Reprocessing snapshot {snapshot_id} (dry_run={dry_run})")

        result = await snapshot_reprocessing_flow(
            snapshot_id=snapshot_id,
            dry_run=dry_run,
            force=force,
        )
        typer.echo(json.dumps(result, indent=2, default=str))

    asyncio.run(run())


storage_app = typer.Typer()
app.add_typer(storage_app, name="storage")


@storage_app.command("migrate")
def storage_migrate(
    dry_run: bool = typer.Option(False, "--dry-run"),
):
    async def run():
        from sqlalchemy import text

        from .core.database import SessionLocal
        from .storage.service import get_storage_service

        storage = get_storage_service()
        typer.echo(f"Migrating to {storage.backend.__class__.__name__} (dry_run={dry_run})")

        async with SessionLocal() as session:
            result = await session.execute(
                text("SELECT id, content, checksum FROM bronze.raw_payloads WHERE id NOT IN (SELECT DISTINCT run_id FROM bronze.storage_objects WHERE run_id IS NOT NULL)")
            )
            rows = result.fetchall()

            for row in rows:
                payload_id, content, checksum = row
                typer.echo(f"Migrating payload {payload_id}...")

                if not dry_run:
                    import json
                    data = json.dumps(content, ensure_ascii=False).encode()
                    object_key = f"bronze/migrated/payload_{payload_id}/{checksum}.json"
                    await storage.put_object(
                        key=object_key,
                        data=data,
                        content_type="application/json",
                        metadata={"migrated_from": "raw_payloads", "original_id": str(payload_id)},
                    )
                    await session.execute(
                        text("INSERT INTO bronze.storage_objects (run_id, bucket, object_key, checksum, size_bytes, format, persistence_state) VALUES (:run_id, :bucket, :key, :checksum, :size, :format, 'completed')"),
                        {"run_id": payload_id, "bucket": storage.bucket, "key": object_key, "checksum": checksum, "size": len(data), "format": "json"},
                    )
                    await session.commit()
                typer.echo(f"  -> {object_key}")

    asyncio.run(run())


@storage_app.command("verify")
def storage_verify():
    async def run():
        from .monitoring.reconciliation import reconcile_storage_objects

        result = await reconcile_storage_objects()
        typer.echo(json.dumps(result, indent=2, default=str))

    asyncio.run(run())


gold_app = typer.Typer()
app.add_typer(gold_app, name="gold")


@gold_app.command("refresh")
def gold_refresh(
    municipalities: str | None = typer.Option(None, "--municipalities"),
):
    async def run():
        from .pipelines.gold import gold_pipeline

        territory_codes = municipalities.split(",") if municipalities else ["3542602", "3514809"]
        context = await gold_pipeline.execute(
            pipeline_code="gold-consolidation",
            territory_codes=territory_codes,
        )
        typer.echo(f"Gold refresh: {context.run.status.value} (inserted: {context.records_inserted})")

    asyncio.run(run())


freshness_app = typer.Typer()
app.add_typer(freshness_app, name="freshness")


@freshness_app.command("check")
def freshness_check(
    municipalities: str | None = typer.Option(None, "--municipalities"),
):
    async def run():
        from .monitoring.freshness import check_all_freshness

        territory_codes = municipalities.split(",") if municipalities else ["3542602", "3514809"]
        results = await check_all_freshness(territory_codes)
        for r in results:
            typer.echo(f"{r['dataset']}: {r['overall_state']} (fresh: {r['territories_fresh']}, stale: {r['territories_stale']})")

    asyncio.run(run())


orchestration_app = typer.Typer()
app.add_typer(orchestration_app, name="orchestration")


@orchestration_app.command("bootstrap")
def orchestration_bootstrap():
    async def run():
        from .orchestration.deployments import register_all_deployments

        typer.echo("Registering Prefect deployments...")
        await register_all_deployments()
        typer.echo("Deployments registered successfully")

    asyncio.run(run())


@orchestration_app.command("register-deployments")
def orchestration_register_deployments():
    async def run():
        from prefect import serve

        from .orchestration.deployments import build_deployments

        deployments = build_deployments()
        typer.echo(f"Starting {len(deployments)} deployments...")
        await serve(*deployments)

    asyncio.run(run())


geo_app = typer.Typer()
app.add_typer(geo_app, name="geo")


@geo_app.command("fetch")
def geo_fetch(
    level: str = typer.Option("municipality", "--level", help="Geometry level: municipality, immediate, intermediate, micro, meso"),
    state: int = typer.Option(35, "--state", help="State code (e.g., 35 for SP)"),
):
    async def run():
        from .connectors.ibge import IBGEGeoConnector

        connector = IBGEGeoConnector()
        if level == "municipality":
            data = await connector.fetch_geometries(state, "municipality")
        else:
            data = await connector.fetch_regional_groups(state, level)
        typer.echo(f"Fetched {len(data.get('features', []))} features for {level}")

    asyncio.run(run())


@geo_app.command("geometry")
def geo_geometry(
    code: str = typer.Option(..., "--code", help="Municipality code"),
    simplified: bool = typer.Option(False, "--simplified", help="Return simplified geometry"),
):
    async def run():
        from sqlalchemy import text
        from .core.database import SessionLocal

        async with SessionLocal() as session:
            res = await session.execute(
                text("""
                    SELECT ST_AsGeoJSON(geometry) as geom, ST_AsGeoJSON(geometry_simplified) as geom_simp
                    FROM silver.municipality_geometries WHERE territory_code = :code
                """),
                {"code": code},
            )
            row = res.first()
            if not row:
                typer.echo(f"Geometry not found for {code}")
                raise typer.Exit(1)
            import json
            geom = json.loads(row.geom_simp if simplified and row.geom_simp else row.geom)
            typer.echo(json.dumps(geom, indent=2))

    asyncio.run(run())


@geo_app.command("neighbors")
def geo_neighbors(
    code: str = typer.Option(..., "--code", help="Municipality code"),
):
    async def run():
        from sqlalchemy import text
        from .core.database import SessionLocal

        async with SessionLocal() as session:
            res = await session.execute(
                text("""
                    SELECT ta.neighbor_code, t.name, ta.shared_border_length_km
                    FROM silver.territory_adjacency ta
                    JOIN silver.territories t ON t.code = ta.neighbor_code
                    WHERE ta.territory_code = :code
                """),
                {"code": code},
            )
            for row in res:
                typer.echo(f"{row.neighbor_code} | {row.name} | {row.shared_border_length_km or 'N/A'} km")

    asyncio.run(run())


@geo_app.command("regional-groups")
def geo_regional_groups(
    level: str | None = typer.Option(None, "--level", help="Filter by level"),
    uf: str | None = typer.Option(None, "--uf", help="Filter by UF"),
):
    async def run():
        from sqlalchemy import text
        from .core.database import SessionLocal

        async with SessionLocal() as session:
            q = "SELECT code, name, level, uf, jsonb_array_length(member_codes) as count FROM silver.regional_groups WHERE 1=1"
            params = {}
            if level:
                q += " AND level = :level"
                params["level"] = level
            if uf:
                q += " AND uf = :uf"
                params["uf"] = uf
            q += " ORDER BY level, code"
            res = await session.execute(text(q), params)
            for row in res:
                typer.echo(f"{row.code} | {row.name} | {row.level} | {row.uf} | {row.count} members")

    asyncio.run(run())


@geo_app.command("spatial-indicators")
def geo_spatial_indicators(
    code: str = typer.Option(..., "--code", help="Municipality code"),
    indicator: str | None = typer.Option(None, "--indicator", help="Filter by indicator"),
):
    async def run():
        from sqlalchemy import text
        from .core.database import SessionLocal

        async with SessionLocal() as session:
            q = "SELECT indicator_code, reference_period, value, unit FROM gold.spatial_indicators WHERE territory_code = :code"
            params = {"code": code}
            if indicator:
                q += " AND indicator_code = :indicator"
                params["indicator"] = indicator
            q += " ORDER BY indicator_code, reference_period"
            res = await session.execute(text(q), params)
            for row in res:
                typer.echo(f"{row.indicator_code} | {row.reference_period} | {row.value} {row.unit or ''}")

    asyncio.run(run())


@geo_app.command("distance")
def geo_distance(
    from_code: str = typer.Option(..., "--from", help="Origin municipality code"),
    to_code: str = typer.Option(..., "--to", help="Destination municipality code"),
):
    async def run():
        from sqlalchemy import text
        from .core.database import SessionLocal

        async with SessionLocal() as session:
            res = await session.execute(
                text("""
                    SELECT ST_Distance(mg1.centroid::geography, mg2.centroid::geography) / 1000.0 as dist
                    FROM silver.municipality_geometries mg1
                    JOIN silver.municipality_geometries mg2 ON mg2.territory_code = :to_code
                    WHERE mg1.territory_code = :from_code
                """),
                {"from_code": from_code, "to_code": to_code},
            )
            row = res.first()
            if row and row.dist:
                typer.echo(f"Distance: {float(row.dist):.2f} km")
            else:
                typer.echo("Could not calculate distance")

    asyncio.run(run())


auth_app = typer.Typer()
app.add_typer(auth_app, name="auth")


@auth_app.command("create-user")
def auth_create_user(
    username: str = typer.Option(..., "--username"),
    email: str = typer.Option(..., "--email"),
    password: str = typer.Option(..., "--password"),
    full_name: str | None = typer.Option(None, "--full-name"),
    superuser: bool = typer.Option(False, "--superuser"),
):
    async def run():
        from .security.auth import create_user

        user = await create_user(username=username, email=email, password=password, full_name=full_name, is_superuser=superuser)
        typer.echo(f"Created user: {user.username} (id={user.id})")

    asyncio.run(run())


@auth_app.command("create-api-key")
def auth_create_api_key(
    name: str = typer.Option(..., "--name"),
    scopes: str = typer.Option("", "--scopes", help="Comma-separated scopes"),
    rpm: int = typer.Option(60, "--rpm"),
    rph: int = typer.Option(1000, "--rph"),
    expires_days: int | None = typer.Option(None, "--expires-days"),
    description: str = typer.Option("", "--description"),
):
    async def run():
        from datetime import datetime, timedelta
        from .security.auth import create_api_key

        expires_at = None
        if expires_days:
            expires_at = datetime.utcnow() + timedelta(days=expires_days)

        scope_list = [s.strip() for s in scopes.split(",")] if scopes else []
        api_key, full_key = await create_api_key(
            name=name,
            scopes=scope_list,
            rate_limit_rpm=rpm,
            rate_limit_rph=rph,
            expires_at=expires_at,
            description=description,
        )
        typer.echo(f"API Key created: {full_key}")
        typer.echo(f"Key ID: {api_key.id}, Prefix: {api_key.key_prefix}")
        typer.echo("Save this key - it will not be shown again!")

    asyncio.run(run())


@auth_app.command("list-api-keys")
def auth_list_api_keys():
    async def run():
        from sqlalchemy import text
        from .core.database import SessionLocal

        async with SessionLocal() as session:
            res = await session.execute(text("SELECT id, name, key_prefix, scopes, rate_limit_rpm, rate_limit_rph, expires_at, is_active, last_used_at, created_at FROM security.api_keys ORDER BY created_at DESC"))
            for row in res:
                typer.echo(f"{row.id} | {row.name} | {row.key_prefix} | {row.scopes} | RPM:{row.rate_limit_rpm} RPH:{row.rate_limit_rph} | Active:{row.is_active} | Created:{row.created_at}")

    asyncio.run(run())


@auth_app.command("revoke-api-key")
def auth_revoke_api_key(key_id: int = typer.Option(..., "--id")):
    async def run():
        from .security.auth import revoke_api_key

        success = await revoke_api_key(key_id)
        if success:
            typer.echo(f"API key {key_id} revoked")
        else:
            typer.echo(f"API key {key_id} not found")

    asyncio.run(run())


quality_app = typer.Typer()
app.add_typer(quality_app, name="quality")


@quality_app.command("contracts")
def quality_contracts():
    async def run():
        from sqlalchemy import text
        from .core.database import SessionLocal

        async with SessionLocal() as session:
            res = await session.execute(text("SELECT name, version, dataset_code, layer, description FROM quality.data_contracts ORDER BY name, version"))
            for row in res:
                typer.echo(f"{row.name} v{row.version} | {row.dataset_code or 'N/A'} | {row.layer or 'N/A'} | {row.description}")

    asyncio.run(run())


@quality_app.command("metrics")
def quality_metrics(
    dataset: str = typer.Option(..., "--dataset"),
    territory: str | None = typer.Option(None, "--territory"),
    indicator: str | None = typer.Option(None, "--indicator"),
    limit: int = typer.Option(20, "--limit"),
):
    async def run():
        from sqlalchemy import text
        from .core.database import SessionLocal

        async with SessionLocal() as session:
            q = "SELECT * FROM quality.data_quality_metrics WHERE dataset_code = :dataset"
            params = {"dataset": dataset, "limit": limit}
            if territory:
                q += " AND territory_code = :territory"
                params["territory"] = territory
            if indicator:
                q += " AND indicator_code = :indicator"
                params["indicator"] = indicator
            q += " ORDER BY measured_at DESC LIMIT :limit"
            res = await session.execute(text(q), params)
            for row in res:
                typer.echo(f"{row.metric_name} | {row.metric_value} | threshold:{row.threshold_value or 'N/A'} | {row.status} | {row.measured_at}")

    asyncio.run(run())


governance_app = typer.Typer()
app.add_typer(governance_app, name="governance")


@governance_app.command("audit-log")
def governance_audit_log(
    event_type: str | None = typer.Option(None, "--event-type"),
    actor_type: str | None = typer.Option(None, "--actor-type"),
    limit: int = typer.Option(20, "--limit"),
):
    async def run():
        from sqlalchemy import text
        from .core.database import SessionLocal

        async with SessionLocal() as session:
            q = "SELECT * FROM governance.audit_log WHERE 1=1"
            params = {"limit": limit}
            if event_type:
                q += " AND event_type = :event_type"
                params["event_type"] = event_type
            if actor_type:
                q += " AND actor_type = :actor_type"
                params["actor_type"] = actor_type
            q += " ORDER BY created_at DESC LIMIT :limit"
            res = await session.execute(text(q), params)
            for row in res:
                typer.echo(f"{row.created_at} | {row.event_category}.{row.event_type} | {row.actor_type}:{row.actor_id} | {row.action} | {row.outcome} | {row.resource_type}:{row.resource_id}")

    asyncio.run(run())


@governance_app.command("lineage")
def governance_lineage(
    node_type: str = typer.Option(..., "--type"),
    node_id: str = typer.Option(..., "--id"),
    direction: str = typer.Option("both", "--direction", help="upstream, downstream, or both"),
    depth: int = typer.Option(3, "--depth"),
):
    async def run():
        from .governance.lineage import get_upstream_lineage, get_downstream_lineage, get_full_lineage_graph

        if direction in ("upstream", "both"):
            typer.echo("=== UPSTREAM ===")
            edges = await get_upstream_lineage(node_type, node_id, depth)
            for e in edges:
                typer.echo(f"  {e.source_type}:{e.source_id} --[{e.relationship_type}]--> {e.target_type}:{e.target_id} (pipeline: {e.pipeline_code})")

        if direction in ("downstream", "both"):
            typer.echo("=== DOWNSTREAM ===")
            edges = await get_downstream_lineage(node_type, node_id, depth)
            for e in edges:
                typer.echo(f"  {e.source_type}:{e.source_id} --[{e.relationship_type}]--> {e.target_type}:{e.target_id} (pipeline: {e.pipeline_code})")

        if direction == "both":
            typer.echo("=== GRAPH ===")
            graph = await get_full_lineage_graph(node_type, node_id, depth)
            typer.echo(f"Center: {graph['center']}")
            typer.echo(f"Nodes: {len(graph['nodes'])}")
            typer.echo(f"Edges: {len(graph['edges'])}")

    asyncio.run(run())


@governance_app.command("policies")
def governance_policies(
    dataset: str | None = typer.Option(None, "--dataset"),
):
    async def run():
        from sqlalchemy import text
        from .core.database import SessionLocal

        async with SessionLocal() as session:
            q = "SELECT dataset_code, policy_type, policy_config, applies_to_roles, applies_to_scopes, enabled FROM governance.data_catalog_policies WHERE 1=1"
            params = {}
            if dataset:
                q += " AND dataset_code = :dataset"
                params["dataset"] = dataset
            q += " ORDER BY dataset_code, policy_type"
            res = await session.execute(text(q), params)
            for row in res:
                typer.echo(f"{row.dataset_code} | {row.policy_type} | {row.policy_config} | Roles:{row.applies_to_roles} | Scopes:{row.applies_to_scopes} | Enabled:{row.enabled}")

    asyncio.run(run())


access_app = typer.Typer()
app.add_typer(access_app, name="access")


@access_app.command("queries")
def access_queries(
    limit: int = typer.Option(20, "--limit"),
):
    async def run():
        from sqlalchemy import text
        from .core.database import SessionLocal

        async with SessionLocal() as session:
            res = await session.execute(text("SELECT id, name, description, is_public, owner_type, owner_id, created_at FROM access.saved_queries ORDER BY created_at DESC LIMIT :limit"), {"limit": limit})
            for row in res:
                typer.echo(f"{row.id} | {row.name} | {row.description[:50]} | Public:{row.is_public} | Owner:{row.owner_type}:{row.owner_id}")

    asyncio.run(run())


@access_app.command("query-create")
def access_query_create(
    name: str = typer.Option(..., "--name"),
    sql: str = typer.Option(..., "--sql"),
    description: str = typer.Option("", "--description"),
    public: bool = typer.Option(False, "--public"),
):
    async def run():
        from .access.query_engine import create_saved_query

        qid = await create_saved_query(name=name, sql_query=sql, description=description, is_public=public)
        typer.echo(f"Created query {qid}: {name}")

    asyncio.run(run())


@access_app.command("query-run")
def access_query_run(
    query_id: int | None = typer.Option(None, "--id"),
    sql: str | None = typer.Option(None, "--sql"),
    params: str = typer.Option("{}", "--params"),
):
    async def run():
        import json
        from .access.query_engine import SQLQueryEngine, get_saved_query

        engine = SQLQueryEngine()

        if query_id:
            sq = await get_saved_query(query_id)
            if not sq:
                typer.echo(f"Query {query_id} not found")
                raise typer.Exit(1)
            sql_query = sq["sql_query"]
            parameters = {**sq.get("parameters", {}), **json.loads(params)}
        elif sql:
            sql_query = sql
            parameters = json.loads(params)
        else:
            typer.echo("Either --id or --sql must be provided")
            raise typer.Exit(1)

        result = await engine.execute(sql_query, parameters, actor_type="cli", actor_id="cli")
        typer.echo(f"Columns: {result.columns}")
        typer.echo(f"Rows: {result.row_count}")
        typer.echo(f"Time: {result.execution_time_ms}ms")
        for row in result.rows[:10]:
            typer.echo(f"  {row}")

    asyncio.run(run())


@access_app.command("exports")
def access_exports(
    limit: int = typer.Option(20, "--limit"),
):
    async def run():
        from sqlalchemy import text
        from .core.database import SessionLocal

        async with SessionLocal() as session:
            res = await session.execute(text("SELECT id, name, format, status, row_count, file_size_bytes, created_at FROM access.exports ORDER BY created_at DESC LIMIT :limit"), {"limit": limit})
            for row in res:
                typer.echo(f"{row.id} | {row.name} | {row.format} | {row.status} | Rows:{row.row_count} | Size:{row.file_size_bytes}")

    asyncio.run(run())


@access_app.command("export-create")
def access_export_create(
    name: str = typer.Option(..., "--name"),
    query_id: int = typer.Option(..., "--query-id"),
    format: str = typer.Option("parquet", "--format"),
    description: str = typer.Option("", "--description"),
):
    async def run():
        from .access.export import create_export, generate_export

        eid = await create_export(name=name, description=description, query_id=query_id, format=format)
        typer.echo(f"Created export {eid}, generating...")
        result = await generate_export(eid)
        typer.echo(f"Export complete: {result.storage_key} ({result.file_size_bytes} bytes, {result.row_count} rows)")

    asyncio.run(run())


@access_app.command("webhooks")
def access_webhooks(
    limit: int = typer.Option(20, "--limit"),
):
    async def run():
        from sqlalchemy import text
        from .core.database import SessionLocal

        async with SessionLocal() as session:
            res = await session.execute(text("SELECT id, name, url, events, is_active, failure_count FROM access.webhook_subscriptions ORDER BY created_at DESC LIMIT :limit"), {"limit": limit})
            for row in res:
                typer.echo(f"{row.id} | {row.name} | {row.url} | {row.events} | Active:{row.is_active} | Failures:{row.failure_count}")

    asyncio.run(run())


@access_app.command("webhook-create")
def access_webhook_create(
    name: str = typer.Option(..., "--name"),
    url: str = typer.Option(..., "--url"),
    events: str = typer.Option(..., "--events", help="Comma-separated event types"),
):
    async def run():
        from .access.webhooks import create_webhook_subscription

        event_list = [e.strip() for e in events.split(",")]
        sid = await create_webhook_subscription(name=name, url=url, events=event_list)
        typer.echo(f"Created webhook subscription {sid}: {name}")

    asyncio.run(run())


@access_app.command("versions")
def access_versions():
    async def run():
        from sqlalchemy import text
        from .core.database import SessionLocal

        async with SessionLocal() as session:
            res = await session.execute(text("SELECT version, title, deprecated, released_at FROM access.api_versions ORDER BY released_at DESC"))
            for row in res:
                typer.echo(f"{row.version} | {row.title} | Deprecated:{row.deprecated} | Released:{row.released_at}")

    asyncio.run(run())


@access_app.command("version-register")
def access_version_register(
    version: str = typer.Option(..., "--version"),
    title: str = typer.Option(..., "--title"),
    description: str = typer.Option("", "--description"),
    deprecated: bool = typer.Option(False, "--deprecated"),
):
    async def run():
        from .access.versions import register_api_version

        await register_api_version(version=version, title=title, description=description, deprecated=deprecated)
        typer.echo(f"Registered API version {version}: {title}")

    asyncio.run(run())


integration_app = typer.Typer()
app.add_typer(integration_app, name="integration")


catalog_app = typer.Typer()
app.add_typer(catalog_app, name="catalog")


@catalog_app.command("discover")
def catalog_discover(
    source: str | None = typer.Option(None, "--source", help="Filter by source (IBGE, INEP, CAGED, RAIS, SICONFI, INMET, TURISMO)"),
    persist: bool = typer.Option(False, "--persist", help="Persist discovered datasets to catalog"),
):
    async def run():
        from .catalog.discovery import discovery_engine, dataset_registry

        typer.echo(f"Discovering datasets from {source or 'all sources'}...")
        result = await discovery_engine.discover_all(source)

        typer.echo(f"Found {len(result['datasets'])} datasets and {len(result['resources'])} resources")
        if result["errors"]:
            typer.echo(f"Errors: {len(result['errors'])}")
            for err in result["errors"]:
                typer.echo(f"  {err}")

        if persist:
            stats = await discovery_engine.persist_discovery(result)
            typer.echo(f"Persisted: {stats}")

    asyncio.run(run())


@catalog_app.command("datasets")
def catalog_datasets(
    connector: str | None = typer.Option(None, "--connector"),
    category: str | None = typer.Option(None, "--category"),
    limit: int = typer.Option(50, "--limit"),
):
    async def run():
        from .catalog.discovery import dataset_registry

        datasets = await dataset_registry.list_datasets(connector_id=connector, category=category, limit=limit)
        for d in datasets:
            typer.echo(f"{d['id']} | {d['external_id']} | {d['name']} | {d['category']}/{d['subcategory']} | {d['format']} | Periods: {len(d.get('available_periods', []))}")

    asyncio.run(run())


@catalog_app.command("search")
def catalog_search(
    query: str = typer.Option(..., "--query"),
    limit: int = typer.Option(20, "--limit"),
):
    async def run():
        from .catalog.discovery import dataset_registry

        datasets = await dataset_registry.search_datasets(query, limit)
        for d in datasets:
            typer.echo(f"{d['id']} | {d['external_id']} | {d['name']} | {d['category']}/{d['subcategory']}")

    asyncio.run(run())


from .config.vale_do_ribeira import VALE_DO_RIBEIRA_CODES, VALE_DO_RIBEIRA_CODES_CSV, VALE_DO_RIBEIRA_MUNICIPIOS


@catalog_app.command("ingest-domain")
def catalog_ingest_domain(
    domain: str = typer.Option(..., "--domain", help="Domain: education, employment, labor, finance, weather, tourism"),
    year: int | None = typer.Option(None, "--year"),
    municipalities: str = typer.Option("3542602,3514809", "--municipalities"),
):
    async def run():
        from .connectors.registry.registry import get

        domain_connectors = {
            "education": "inep_education",
            "employment": "caged_employment",
            "labor": "rais_labor_market",
            "finance": "siconfi_public_finance",
            "weather": "inmet_weather",
            "tourism": "turismo_tourism",
        }

        connector_id = domain_connectors.get(domain)
        if not connector_id:
            typer.echo(f"Unknown domain: {domain}")
            raise typer.Exit(1)

        connector = get(connector_id)
        if not connector:
            typer.echo(f"Connector not found: {connector_id}")
            raise typer.Exit(1)

        muni_codes = municipalities.split(",")
        typer.echo(f"Ingesting {domain} data for {len(muni_codes)} municipalities...")

        datasets = await connector.discover_datasets()
        for ds in datasets:
            typer.echo(f"  Dataset: {ds['external_id']} - {ds['name']}")
            resources = await connector.discover_resources(ds["external_id"])
            for res in resources:
                if year and str(year) not in res.get("name", ""):
                    continue
                typer.echo(f"    Resource: {res['name']} ({res['format']})")
                file_info = await connector.download_resource(res, f"/tmp/{domain}_{res['resource_id']}")
                if file_info.get("success"):
                    parsed = await connector.parse_resource(file_info["file_path"], res)
                    typer.echo(f"      Parsed {len(parsed)} records")
                    transformed = await connector.transform_data(parsed, ds)
                    typer.echo(f"      Transformed {len(transformed)} records")
                    validated, errors = await connector.validate_data(transformed, ds)
                    if validated:
                        result = await connector.publish_data(transformed, ds)
                        typer.echo(f"      Published: {result}")
                    else:
                        typer.echo(f"      Validation errors: {len(errors)}")

    asyncio.run(run())


@catalog_app.command("ingest-vale-do-ribeira")
def catalog_ingest_vale_do_ribeira(
    domain: str = typer.Option(..., "--domain", help="Domain: education, employment, labor, finance, weather, tourism"),
    year: int | None = typer.Option(None, "--year"),
):
    """Ingest domain data for all 23 Vale do Ribeira municipalities."""
    async def run():
        from .connectors.registry.registry import get

        domain_connectors = {
            "education": "inep_education",
            "employment": "caged_employment",
            "labor": "rais_labor_market",
            "finance": "siconfi_public_finance",
            "weather": "inmet_weather",
            "tourism": "turismo_tourism",
        }

        connector_id = domain_connectors.get(domain)
        if not connector_id:
            typer.echo(f"Unknown domain: {domain}")
            raise typer.Exit(1)

        connector = get(connector_id)
        if not connector:
            typer.echo(f"Connector not found: {connector_id}")
            raise typer.Exit(1)

        muni_codes = VALE_DO_RIBEIRA_CODES
        typer.echo(f"Ingesting {domain} data for {len(muni_codes)} Vale do Ribeira municipalities...")
        typer.echo(f"Codes: {VALE_DO_RIBEIRA_CODES_CSV}")

        datasets = await connector.discover_datasets()
        for ds in datasets:
            typer.echo(f"  Dataset: {ds['external_id']} - {ds['name']}")
            resources = await connector.discover_resources(ds["external_id"])
            for res in resources:
                if year and str(year) not in res.get("name", ""):
                    continue
                typer.echo(f"    Resource: {res['name']} ({res['format']})")
                file_info = await connector.download_resource(res, f"/tmp/{domain}_{res['resource_id']}")
                if file_info.get("success"):
                    parsed = await connector.parse_resource(file_info["file_path"], res)
                    # Filter to only Vale do Ribeira municipalities
                    filtered = [r for r in parsed if r.get("municipality_code", r.get("code_muni", r.get("municipio_codigo", ""))) in muni_codes]
                    typer.echo(f"      Parsed {len(parsed)} records, filtered to {len(filtered)} for Vale do Ribeira")
                    transformed = await connector.transform_data(filtered, ds)
                    typer.echo(f"      Transformed {len(transformed)} records")
                    validated, errors = await connector.validate_data(transformed, ds)
                    if validated:
                        result = await connector.publish_data(transformed, ds)
                        typer.echo(f"      Published: {result}")
                    else:
                        typer.echo(f"      Validation errors: {len(errors)}")

    asyncio.run(run())


@catalog_app.command("list-vale-do-ribeira")
def catalog_list_vale_do_ribeira():
    """List all 23 Vale do Ribeira municipalities with IBGE codes."""
    typer.echo("VALE DO RIBEIRA - 23 Municípios:")
    typer.echo("=" * 50)
    for m in VALE_DO_RIBEIRA_MUNICIPIOS:
        typer.echo(f"  {m['code_ibge7']} | {m['name']} | {m['uf']}")
    typer.echo("=" * 50)
    typer.echo(f"Total: {len(VALE_DO_RIBEIRA_MUNICIPIOS)}")
    typer.echo(f"CSV: {VALE_DO_RIBEIRA_CODES_CSV}")


@catalog_app.command("process")
def catalog_process(
    resource_id: int = typer.Option(..., "--resource-id"),
    dataset_id: int = typer.Option(..., "--dataset-id"),
    resume: bool = typer.Option(True, "--resume/--no-resume"),
):
    async def run():
        from .catalog.processor import large_dataset_processor
        from .catalog.discovery import dataset_registry

        resource = await dataset_registry.get_resources(dataset_id)
        res = next((r for r in resource if r["id"] == resource_id), None)
        if not res:
            typer.echo(f"Resource {resource_id} not found in dataset {dataset_id}")
            raise typer.Exit(1)

        typer.echo(f"Processing resource {resource_id} from dataset {dataset_id}...")
        result = await large_dataset_processor.process_resource(
            resource_id=resource_id,
            dataset_id=dataset_id,
            download_url=res["download_url"],
            format=res["format"],
            compression=res.get("compression", "none"),
            resume_from_checkpoint=resume
        )

        typer.echo(f"Result: {result.success}")
        typer.echo(f"  Rows processed: {result.rows_processed}")
        typer.echo(f"  Rows failed: {result.rows_failed}")
        typer.echo(f"  Bytes processed: {result.bytes_processed}")
        typer.echo(f"  Checksum: {result.checksum}")
        typer.echo(f"  Output: {result.output_path}")
        if result.error:
            typer.echo(f"  Error: {result.error}")

    asyncio.run(run())


territory_app = typer.Typer()
app.add_typer(territory_app, name="territory")


@territory_app.command("resolve")
def territory_resolve(
    value: str = typer.Option(..., "--value"),
    type: str = typer.Option("auto", "--type", help="ibge7, ibge6, name, uf, coordinate, siafi, siconfi, rais, caged, inep, turismo"),
):
    async def run():
        from .territory.resolver import territory_resolver

        result = await territory_resolver.resolve(value, type)
        typer.echo(f"Input: {result.input_value} ({result.input_type})")
        typer.echo(f"Resolved: {result.resolved_code} | {result.resolved_name} | {result.resolved_uf}")
        typer.echo(f"Type: {result.resolution_type} | Confidence: {result.confidence}")
        if result.alternatives:
            typer.echo("Alternatives:")
            for alt in result.alternatives:
                typer.echo(f"  {alt['code']} | {alt['name']} | {alt['uf']}")

    asyncio.run(run())


@territory_app.command("bulk-resolve")
def territory_bulk_resolve(
    values: str = typer.Option(..., "--values", help="Comma-separated values"),
    type: str = typer.Option("auto", "--type"),
):
    async def run():
        from .territory.resolver import territory_resolver

        vals = [(v.strip(), type) for v in values.split(",")]
        results = await territory_resolver.bulk_resolve(vals)

        for r in results:
            status = "OK" if r.resolved_code else "FAILED"
            typer.echo(f"{status} | {r.input_value} -> {r.resolved_code or 'N/A'} ({r.resolution_type}, {r.confidence})")

    asyncio.run(run())


@territory_app.command("populate")
def territory_populate():
    async def run():
        from .territory.resolver import territory_resolver

        typer.echo("Populating territory codes from IBGE...")
        await territory_resolver.populate_from_ibge()
        typer.echo("Done")

    asyncio.run(run())


@territory_app.command("resolve-vale-do-ribeira")
def territory_resolve_vale_do_ribeira():
    """Resolve all 23 Vale do Ribeira municipalities."""
    async def run():
        from .territory.resolver import territory_resolver
        from .config.vale_do_ribeira import VALE_DO_RIBEIRA_CODES, VALE_DO_RIBEIRA_MUNICIPIOS

        typer.echo("Resolving all 23 Vale do Ribeira municipalities...")
        for m in VALE_DO_RIBEIRA_MUNICIPIOS:
            result = await territory_resolver.resolve(m["code_ibge7"], "ibge7")
            status = "OK" if result.resolved_code else "FAILED"
            typer.echo(f"{status} | {result.input_value} -> {result.resolved_code} | {result.resolved_name} | {result.resolved_uf}")

    asyncio.run(run())


@territory_app.command("list-vale-do-ribeira")
def territory_list_vale_do_ribeira():
    """List all 23 Vale do Ribeira municipalities with IBGE codes."""
    from .config.vale_do_ribeira import VALE_DO_RIBEIRA_MUNICIPIOS, VALE_DO_RIBEIRA_CODES_CSV

    typer.echo("VALE DO RIBEIRA - 23 Municípios:")
    typer.echo("=" * 50)
    for m in VALE_DO_RIBEIRA_MUNICIPIOS:
        typer.echo(f"  {m['code_ibge7']} | {m['name']} | {m['uf']}")
    typer.echo("=" * 50)
    typer.echo(f"Total: {len(VALE_DO_RIBEIRA_MUNICIPIOS)}")
    typer.echo(f"CSV: {VALE_DO_RIBEIRA_CODES_CSV}")


doctor_app = typer.Typer()
app.add_typer(doctor_app, name="doctor")


@doctor_app.command("check")
def doctor_check():
    async def run():
        from .connectors.registry.registry import health_check_all, all_connectors

        typer.echo("Checking connector health...")
        results = await health_check_all()

        for cid, healthy in results.items():
            status = "HEALTHY" if healthy else "UNHEALTHY"
            typer.echo(f"  {cid}: {status}")

        total = len(results)
        healthy_count = sum(1 for h in results.values() if h)
        typer.echo(f"\nTotal: {total}, Healthy: {healthy_count}, Unhealthy: {total - healthy_count}")

    asyncio.run(run())


@doctor_app.command("coverage")
def doctor_coverage(
    domain: str | None = typer.Option(None, "--domain"),
    year: int | None = typer.Option(None, "--year"),
):
    async def run():
        from sqlalchemy import text
        from .core.database import SessionLocal

        domain_tables = {
            "education": "domain.education_inep",
            "employment": "domain.employment_caged",
            "labor": "domain.labor_rais",
            "finance": "domain.finance_siconfi",
            "weather": "domain.weather_inmet",
            "tourism": "domain.tourism_turismo",
        }

        async with SessionLocal() as session:
            for d, table in domain_tables.items():
                if domain and d != domain:
                    continue

                q = f"SELECT COUNT(DISTINCT municipality_code) as muni_count, COUNT(*) as record_count, MIN(year) as min_year, MAX(year) as max_year FROM {table}"
                params = {}
                if year:
                    q += " WHERE year = :year"
                    params["year"] = year

                res = await session.execute(text(q), params)
                row = res.first()
                typer.echo(f"{d}: {row.muni_count} municipalities, {row.record_count} records, years: {row.min_year}-{row.max_year}")

    asyncio.run(run())


@doctor_app.command("imports")
def doctor_imports():
    async def run():
        from sqlalchemy import text
        from .core.database import SessionLocal

        async with SessionLocal() as session:
            res = await session.execute(text("""
                SELECT c.connector_id, c.name, COUNT(d.id) as datasets, COUNT(r.id) as resources
                FROM catalog.connectors c
                LEFT JOIN catalog.datasets d ON d.connector_id = c.id
                LEFT JOIN catalog.dataset_resources r ON r.dataset_id = d.id
                GROUP BY c.connector_id, c.name
                ORDER BY c.connector_id
            """))
            for row in res:
                typer.echo(f"{row.connector_id} | {row.name} | Datasets: {row.datasets} | Resources: {row.resources}")

    asyncio.run(run())


@doctor_app.command("exports")
def doctor_exports():
    async def run():
        from sqlalchemy import text
        from .core.database import SessionLocal

        async with SessionLocal() as session:
            res = await session.execute(text("""
                SELECT e.id, e.name, e.format, e.status, e.row_count, e.file_size_bytes, e.created_at
                FROM access.exports e
                ORDER BY e.created_at DESC LIMIT 20
            """))
            for row in res:
                typer.echo(f"{row.id} | {row.name} | {row.format} | {row.status} | {row.row_count} rows | {row.file_size_bytes} bytes | {row.created_at}")

    asyncio.run(run())


@integration_app.command("sources")
def integration_sources(
    limit: int = typer.Option(20, "--limit"),
):
    async def run():
        from sqlalchemy import text
        from .core.database import SessionLocal

        async with SessionLocal() as session:
            res = await session.execute(text("SELECT id, name, code, base_url, is_active, created_at, updated_at FROM integration.external_sources ORDER BY created_at DESC LIMIT :limit"), {"limit": limit})
            for row in res:
                typer.echo(f"{row.id} | {row.name} | {row.code} | {row.base_url} | Active:{row.is_active} | Created:{row.created_at}")

    asyncio.run(run())


@integration_app.command("source-create")
def integration_source_create(
    name: str = typer.Option(..., "--name"),
    code: str = typer.Option(..., "--code"),
    url: str = typer.Option(..., "--url"),
    schedule: str = typer.Option("", "--schedule"),
):
    async def run():
        from .integration.sync import create_external_source

        sid = await create_external_source(name=name, source_type=code, base_url=url, schedule_cron=schedule or None)
        typer.echo(f"Created external source {sid}: {name}")

    asyncio.run(run())


@integration_app.command("jobs")
def integration_jobs(
    source_id: int | None = typer.Option(None, "--source-id"),
    limit: int = typer.Option(20, "--limit"),
):
    async def run():
        from sqlalchemy import text
        from .core.database import SessionLocal

        async with SessionLocal() as session:
            q = "SELECT id, name, source_id, sync_mode, is_active, last_sync_at, last_sync_status FROM integration.sync_jobs WHERE 1=1"
            params = {"limit": limit}
            if source_id:
                q += " AND source_id = :source_id"
                params["source_id"] = source_id
            q += " ORDER BY created_at DESC LIMIT :limit"
            res = await session.execute(text(q), params)
            for row in res:
                typer.echo(f"{row.id} | {row.name} | Source:{row.source_id} | {row.sync_mode} | Active:{row.is_active} | Last:{row.last_sync_at} ({row.last_sync_status})")

    asyncio.run(run())


@integration_app.command("job-create")
def integration_job_create(
    name: str = typer.Option(..., "--name"),
    source_id: int = typer.Option(..., "--source-id"),
    type: str = typer.Option("full", "--type"),
    schedule: str = typer.Option("", "--schedule"),
):
    async def run():
        from .integration.sync import create_sync_job

        jid = await create_sync_job(name=name, external_source_id=source_id, sync_type=type, schedule_cron=schedule or None)
        typer.echo(f"Created sync job {jid}: {name}")

    asyncio.run(run())


@integration_app.command("job-run")
def integration_job_run(
    job_id: int = typer.Option(..., "--id"),
):
    async def run():
        from .integration.sync import run_sync_job

        result = await run_sync_job(job_id)
        if result:
            typer.echo(f"Run {result['id']}: {result['status']} | Processed:{result['records_processed']} Created:{result['records_created']} Updated:{result['records_updated']} Failed:{result['records_failed']}")
            if result.get("error_message"):
                typer.echo(f"Error: {result['error_message']}")
        else:
            typer.echo(f"Job {job_id} not found")

    asyncio.run(run())


@integration_app.command("job-runs")
def integration_job_runs(
    job_id: int = typer.Option(..., "--job-id"),
    limit: int = typer.Option(20, "--limit"),
):
    async def run():
        from sqlalchemy import text
        from .core.database import SessionLocal

        async with SessionLocal() as session:
            res = await session.execute(text("SELECT id, status, started_at, completed_at, records_processed, records_created, records_updated, records_failed, error_message FROM integration.sync_runs WHERE sync_job_id = :job_id ORDER BY started_at DESC LIMIT :limit"), {"job_id": job_id, "limit": limit})
            for row in res:
                typer.echo(f"{row.id} | {row.status} | {row.started_at} -> {row.completed_at} | Processed:{row.records_processed} C:{row.records_created} U:{row.records_updated} F:{row.records_failed} | {row.error_message or ''}")

    asyncio.run(run())
