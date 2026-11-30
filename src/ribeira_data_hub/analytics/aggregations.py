from datetime import datetime
from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..core.database import SessionLocal


async def calculate_derived_indicators(
    territory_codes: Optional[list[str]] = None,
) -> dict[str, Any]:
    territory_codes = territory_codes or ["3542602", "3514809"]
    results = {"calculated": [], "skipped": []}

    async with SessionLocal() as session:
        for code in territory_codes:
            await _calculate_population_growth_rate(session, code)
            await _calculate_gdp_growth_rates(session, code)
            await _calculate_tourism_indicators(session, code)
            results["calculated"].append(code)

    return results


async def _calculate_population_growth_rate(
    session: AsyncSession,
    territory_code: str,
):
    result = await session.execute(
        text("""
            SELECT reference_period, value
            FROM silver.observations
            WHERE territory_code = :code AND indicator_code = 'population_estimate'
            ORDER BY reference_period
        """),
        {"code": territory_code},
    )

    periods = []
    for row in result:
        if row.value is not None:
            periods.append((int(row.reference_period), float(row.value)))

    if len(periods) >= 2:
        periods.sort()
        latest_year, latest_pop = periods[-1]
        prev_year, prev_pop = periods[-2]

        if prev_pop > 0:
            growth_rate = ((latest_pop - prev_pop) / prev_pop) * 100

            await session.execute(
                text("""
                    INSERT INTO gold.derived_indicators
                    (territory_code, indicator_code, reference_period, value, unit, methodology, source_periods, generated_at, version)
                    VALUES (:code, 'population_growth_rate', :period, :value, 'percent', 'YoY growth rate between consecutive estimates', :source, :gen, :ver)
                    ON CONFLICT (territory_code, indicator_code, reference_period) DO UPDATE SET
                        value = EXCLUDED.value,
                        methodology = EXCLUDED.methodology,
                        source_periods = EXCLUDED.source_periods,
                        generated_at = EXCLUDED.generated_at,
                        version = EXCLUDED.version
                """),
                {
                    "code": territory_code,
                    "period": str(latest_year),
                    "value": growth_rate,
                    "source": f'{{"latest": {latest_year}, "previous": {prev_year}}}',
                    "gen": datetime.utcnow(),
                    "ver": datetime.utcnow().strftime("%Y%m%d%H%M%S"),
                },
            )


async def _calculate_gdp_growth_rates(
    session: AsyncSession,
    territory_code: str,
):
    for indicator in ["municipality_gdp", "municipality_gdp_per_capita"]:
        result = await session.execute(
            text("""
                SELECT reference_period, value
                FROM silver.observations
                WHERE territory_code = :code AND indicator_code = :ind
                ORDER BY reference_period
            """),
            {"code": territory_code, "ind": indicator},
        )

        periods = []
        for row in result:
            if row.value is not None:
                periods.append((int(row.reference_period), float(row.value)))

        if len(periods) >= 2:
            periods.sort()
            latest_year, latest_val = periods[-1]
            prev_year, prev_val = periods[-2]

            if prev_val > 0:
                growth_rate = ((latest_val - prev_val) / prev_val) * 100
                derived_code = f"{indicator}_growth_rate_nominal"

                await session.execute(
                    text("""
                        INSERT INTO gold.derived_indicators
                        (territory_code, indicator_code, reference_period, value, unit, methodology, source_periods, generated_at, version)
                        VALUES (:code, :ind, :period, :value, 'percent', 'Nominal YoY growth rate between consecutive years', :source, :gen, :ver)
                        ON CONFLICT (territory_code, indicator_code, reference_period) DO UPDATE SET
                            value = EXCLUDED.value,
                            methodology = EXCLUDED.methodology,
                            source_periods = EXCLUDED.source_periods,
                            generated_at = EXCLUDED.generated_at,
                            version = EXCLUDED.version
                    """),
                    {
                        "code": territory_code,
                        "ind": derived_code,
                        "period": str(latest_year),
                        "value": growth_rate,
                        "source": f'{{"latest": {latest_year}, "previous": {prev_year}}}',
                        "gen": datetime.utcnow(),
                        "ver": datetime.utcnow().strftime("%Y%m%d%H%M%S"),
                    },
                )


async def _calculate_tourism_indicators(
    session: AsyncSession,
    territory_code: str,
):
    population_result = await session.execute(
        text("""
            SELECT value FROM silver.observations
            WHERE territory_code = :code AND indicator_code = 'population_estimate'
            ORDER BY reference_period DESC LIMIT 1
        """),
        {"code": territory_code},
    )
    pop_row = population_result.first()
    population = float(pop_row.value) if pop_row and pop_row.value else None

    if not population:
        return

    categories = [
        ("registered_accommodation_providers", "accommodation_providers_per_1000_residents"),
        ("registered_food_service_providers", "food_service_providers_per_1000_residents"),
        ("registered_travel_agencies", "travel_agencies_per_1000_residents"),
        ("registered_tourism_providers", "registered_tourism_providers_per_1000_residents"),
    ]

    for source_ind, derived_ind in categories:
        result = await session.execute(
            text("""
                SELECT COUNT(*) as count
                FROM silver.tourism_providers
                WHERE municipality_code = :code AND category = :cat
            """),
            {"code": territory_code, "cat": source_ind},
        )
        count_row = result.first()
        count = count_row.count if count_row else 0

        if count > 0:
            rate = (count / population) * 1000

            await session.execute(
                text("""
                    INSERT INTO gold.derived_indicators
                    (territory_code, indicator_code, reference_period, value, unit, methodology, source_periods, generated_at, version)
                    VALUES (:code, :ind, :period, :value, 'per_1000_residents', 'Providers per 1000 residents based on latest population estimate', :source, :gen, :ver)
                    ON CONFLICT (territory_code, indicator_code, reference_period) DO UPDATE SET
                        value = EXCLUDED.value,
                        methodology = EXCLUDED.methodology,
                        source_periods = EXCLUDED.source_periods,
                        generated_at = EXCLUDED.generated_at,
                        version = EXCLUDED.version
                """),
                {
                    "code": territory_code,
                    "ind": derived_ind,
                    "period": str(datetime.utcnow().year),
                    "value": rate,
                    "source": f'{{"provider_count": {count}, "population": {population}}}',
                    "gen": datetime.utcnow(),
                    "ver": datetime.utcnow().strftime("%Y%m%d%H%M%S"),
                },
            )


async def get_latest_periods(
    territory_codes: Optional[list[str]] = None,
    indicators: Optional[list[str]] = None,
) -> dict[str, Any]:
    territory_codes = territory_codes or ["3542602", "3514809"]

    async with SessionLocal() as session:
        results = {}
        for code in territory_codes:
            query = """
                SELECT o.indicator_code, MAX(o.reference_period) as latest_period
                FROM silver.observations o
                WHERE o.territory_code = :code
            """
            params = {"code": code}
            if indicators:
                placeholders = ",".join([f":ind{i}" for i in range(len(indicators))])
                query += f" AND o.indicator_code IN ({placeholders})"
                for i, ind in enumerate(indicators):
                    params[f"ind{i}"] = ind
            query += " GROUP BY o.indicator_code"

            result = await session.execute(text(query), params)
            results[code] = {row.indicator_code: row.latest_period for row in result}

        return results