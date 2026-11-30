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

        if code in ("ibge-localities", "ibge-demography", "ibge-economy", "cadastur-ingestion"):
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
