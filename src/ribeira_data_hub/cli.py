import asyncio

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
