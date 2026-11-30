from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Dict, List, Optional

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from ..core.database import SessionLocal
from ..catalog.datasets import DATASETS


class FreshnessState(str, Enum):
    FRESH = "fresh"
    STALE = "stale"
    UNKNOWN = "unknown"
    UNAVAILABLE = "unavailable"
    INCOMPLETE = "incomplete"


DATASET_FRESHNESS_POLICIES = {
    "population_estimate": {"max_age_days": 400, "grace_period_days": 30, "frequency": "annual"},
    "census_population": {"max_age_days": 3650, "grace_period_days": 365, "frequency": "decennial"},
    "census_territorial_area": {"max_age_days": 3650, "grace_period_days": 365, "frequency": "decennial"},
    "population_density": {"max_age_days": 3650, "grace_period_days": 365, "frequency": "decennial"},
    "municipality_gdp": {"max_age_days": 730, "grace_period_days": 60, "frequency": "annual"},
    "municipality_gdp_per_capita": {"max_age_days": 730, "grace_period_days": 60, "frequency": "annual"},
    "agriculture_gva": {"max_age_days": 730, "grace_period_days": 60, "frequency": "annual"},
    "industry_gva": {"max_age_days": 730, "grace_period_days": 60, "frequency": "annual"},
    "services_gva": {"max_age_days": 730, "grace_period_days": 60, "frequency": "annual"},
    "public_administration_gva": {"max_age_days": 730, "grace_period_days": 60, "frequency": "annual"},
    "registered_accommodation_providers": {"max_age_days": 60, "grace_period_days": 15, "frequency": "monthly"},
    "registered_food_service_providers": {"max_age_days": 60, "grace_period_days": 15, "frequency": "monthly"},
    "registered_travel_agencies": {"max_age_days": 60, "grace_period_days": 15, "frequency": "monthly"},
    "registered_tourism_providers": {"max_age_days": 60, "grace_period_days": 15, "frequency": "monthly"},
}


async def check_dataset_freshness(
    session: AsyncSession,
    dataset_code: str,
    territory_codes: Optional[List[str]] = None,
) -> Dict[str, Any]:
    policy = DATASET_FRESHNESS_POLICIES.get(dataset_code, {"max_age_days": 365, "grace_period_days": 30})

    result = await session.execute(
        text("""
            SELECT
                o.territory_code,
                MAX(o.reference_period) as latest_period,
                MAX(o.created_at) as latest_update,
                COUNT(*) as observation_count
            FROM silver.observations o
            JOIN catalog.indicator_definitions i ON i.code = o.indicator_code
            WHERE i.code = :dataset
            GROUP BY o.territory_code
        """),
        {"dataset": dataset_code},
    )

    territories_checked = 0
    territories_fresh = 0
    territories_stale = 0
    territories_unknown = 0
    details = []

    now = datetime.utcnow()
    max_age = timedelta(days=policy["max_age_days"])
    grace = timedelta(days=policy["grace_period_days"])

    for row in result:
        if territory_codes and row.territory_code not in territory_codes:
            continue

        territories_checked += 1
        latest_period = row.latest_period
        latest_update = row.latest_update
        obs_count = row.observation_count

        if not latest_period or not latest_update:
            state = FreshnessState.UNKNOWN
            territories_unknown += 1
        else:
            try:
                period_year = int(latest_period)
                expected_date = datetime(period_year, 12, 31)
                age = now - expected_date

                if age <= max_age:
                    state = FreshnessState.FRESH
                    territories_fresh += 1
                elif age <= max_age + grace:
                    state = FreshnessState.STALE
                    territories_stale += 1
                else:
                    state = FreshnessState.UNAVAILABLE
                    territories_stale += 1
            except (ValueError, TypeError):
                state = FreshnessState.UNKNOWN
                territories_unknown += 1

        details.append({
            "territory_code": row.territory_code,
            "latest_period": latest_period,
            "latest_update": latest_update.isoformat() if latest_update else None,
            "observation_count": obs_count,
            "state": state.value,
        })

    if territories_checked == 0:
        overall_state = FreshnessState.UNKNOWN
    elif territories_stale > 0:
        overall_state = FreshnessState.STALE
    elif territories_unknown > 0:
        overall_state = FreshnessState.UNKNOWN
    else:
        overall_state = FreshnessState.FRESH

    return {
        "dataset": dataset_code,
        "policy": policy,
        "overall_state": overall_state.value,
        "territories_checked": territories_checked,
        "territories_fresh": territories_fresh,
        "territories_stale": territories_stale,
        "territories_unknown": territories_unknown,
        "details": details,
        "checked_at": now.isoformat(),
    }


async def check_all_freshness(
    territory_codes: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    results = []
    async with SessionLocal() as session:
        for dataset in DATASETS:
            dataset_code = dataset["code"]
            result = await check_dataset_freshness(session, dataset_code, territory_codes)
            results.append(result)
    return results


async def get_freshness_status(
    dataset_code: str,
    territory_code: Optional[str] = None,
) -> Dict[str, Any]:
    async with SessionLocal() as session:
        territory_codes = [territory_code] if territory_code else None
        return await check_dataset_freshness(session, dataset_code, territory_codes)