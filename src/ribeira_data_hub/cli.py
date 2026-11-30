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
