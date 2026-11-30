from datetime import datetime
from decimal import Decimal
from typing import Any, Dict, List, Optional

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..core.database import SessionLocal


AVAILABLE_INDICATORS = [
    "population_estimate",
    "census_population",
    "census_territorial_area",
    "population_density",
    "municipality_gdp",
    "municipality_gdp_per_capita",
    "agriculture_gva",
    "industry_gva",
    "services_gva",
    "public_administration_gva",
    "population_growth_rate",
    "municipality_gdp_growth_rate_nominal",
    "municipality_gdp_per_capita_growth_rate_nominal",
    "accommodation_providers_per_1000_residents",
    "food_service_providers_per_1000_residents",
    "travel_agencies_per_1000_residents",
    "registered_tourism_providers_per_1000_residents",
]


async def compare_municipalities(
    municipality_codes: List[str],
    indicators: Optional[List[str]] = None,
    period: Optional[str] = None,
    period_policy: str = "latest_common",
) -> Dict[str, Any]:
    if len(municipality_codes) < 2:
        return {
            "error": "At least 2 municipalities required for comparison",
            "municipalities": municipality_codes,
        }

    indicators = indicators or AVAILABLE_INDICATORS
    invalid_indicators = [i for i in indicators if i not in AVAILABLE_INDICATORS]
    if invalid_indicators:
        return {
            "error": f"Invalid indicators: {invalid_indicators}",
            "available": AVAILABLE_INDICATORS,
        }

    async with SessionLocal() as session:
        if period:
            comparison_period = period
        else:
            comparison_period = await _find_latest_common_period(session, municipality_codes, indicators)

        if not comparison_period:
            return {
                "error": "No common period found for comparison",
                "municipalities": municipality_codes,
                "indicators": indicators,
            }

        results = []
        for ind in indicators:
            indicator_data = await _get_indicator_for_comparison(session, municipality_codes, ind, comparison_period)
            if indicator_data:
                results.append({
                    "indicator": ind,
                    "period": comparison_period,
                    "values": indicator_data,
                    "comparable": len(indicator_data) == len(municipality_codes),
                })

        metadata = await _get_territory_metadata(session, municipality_codes)

        return {
            "municipalities": municipality_codes,
            "period": comparison_period,
            "period_policy": period_policy,
            "indicators": results,
            "metadata": metadata,
            "generated_at": datetime.utcnow().isoformat(),
        }


async def _find_latest_common_period(
    session: AsyncSession,
    municipality_codes: List[str],
    indicators: List[str],
) -> Optional[str]:
    placeholders = ",".join([f":code{i}" for i in range(len(municipality_codes))])
    params = {f"code{i}": code for i, code in enumerate(municipality_codes)}

    for ind in indicators:
        query = f"""
            SELECT o.reference_period, COUNT(DISTINCT o.territory_code) as count
            FROM silver.observations o
            JOIN catalog.indicator_definitions i ON i.code = o.indicator_code
            WHERE o.territory_code IN ({placeholders}) AND i.code = :indicator
            GROUP BY o.reference_period
            HAVING COUNT(DISTINCT o.territory_code) = :num_codes
            ORDER BY o.reference_period DESC
            LIMIT 1
        """
        params["indicator"] = ind
        params["num_codes"] = len(municipality_codes)

        result = await session.execute(text(query), params)
        row = result.first()
        if row:
            return row.reference_period

    return None


async def _get_indicator_for_comparison(
    session: AsyncSession,
    municipality_codes: List[str],
    indicator: str,
    period: str,
) -> List[Dict[str, Any]]:
    placeholders = ",".join([f":code{i}" for i in range(len(municipality_codes))])
    params = {f"code{i}": code for i, code in enumerate(municipality_codes)}
    params["indicator"] = indicator
    params["period"] = period

    query = f"""
        SELECT o.territory_code, o.value, o.raw_value, o.value_status, o.unit
        FROM silver.observations o
        JOIN catalog.indicator_definitions i ON i.code = o.indicator_code
        WHERE o.territory_code IN ({placeholders}) AND i.code = :indicator AND o.reference_period = :period
    """

    result = await session.execute(text(query), params)
    return [dict(row._mapping) for row in result]


async def _get_territory_metadata(
    session: AsyncSession,
    municipality_codes: List[str],
) -> List[Dict[str, Any]]:
    placeholders = ",".join([f":code{i}" for i in range(len(municipality_codes))])
    params = {f"code{i}": code for i, code in enumerate(municipality_codes)}

    query = f"SELECT code, name, uf, level FROM silver.territories WHERE code IN ({placeholders})"
    result = await session.execute(text(query), params)
    return [dict(row._mapping) for row in result]


async def get_comparison_metadata(
    municipality_codes: List[str],
) -> Dict[str, Any]:
    async with SessionLocal() as session:
        metadata = await _get_territory_metadata(session, municipality_codes)
        return {
            "municipalities": metadata,
            "available_indicators": AVAILABLE_INDICATORS,
        }