import re
from typing import Any, Dict, List, Optional, Tuple

from ..core.database import SessionLocal
from ..pipelines.exceptions import PipelineValidationError


TERRITORY_CODE_PATTERN = re.compile(r"^\d{7}$")
PERIOD_PATTERN = re.compile(r"^\d{4}$")


def validate_territory_code(code: str) -> Tuple[bool, Optional[str]]:
    if not code:
        return False, "Territory code is required"
    if not TERRITORY_CODE_PATTERN.match(code):
        return False, f"Invalid territory code format: {code} (expected 7 digits)"
    return True, None


def validate_period(period: str) -> Tuple[bool, Optional[str]]:
    if not period:
        return False, "Period is required"
    if not PERIOD_PATTERN.match(period):
        return False, f"Invalid period format: {period} (expected YYYY)"
    year = int(period)
    if year < 1900 or year > 2100:
        return False, f"Period out of valid range: {year}"
    return True, None


def validate_numeric_value(value: Any, indicator_code: str = "") -> Tuple[bool, Optional[str], Optional[float]]:
    if value is None:
        return True, None, None
    if isinstance(value, (int, float)):
        return True, None, float(value)
    if isinstance(value, str):
        try:
            return True, None, float(value)
        except ValueError:
            return False, f"Cannot convert to numeric: {value}", None
    return False, f"Invalid value type: {type(value)}", None


def validate_indicator_code(code: str) -> Tuple[bool, Optional[str]]:
    if not code:
        return False, "Indicator code is required"
    known_indicators = {
        "population_estimate", "census_population", "census_territorial_area", "population_density",
        "municipality_gdp", "municipality_gdp_per_capita", "agriculture_gva", "industry_gva",
        "services_gva", "public_administration_gva",
        "registered_accommodation_providers", "registered_food_service_providers",
        "registered_travel_agencies", "registered_tourism_providers",
    }
    if code not in known_indicators:
        return False, f"Unknown indicator code: {code}"
    return True, None


async def validate_observation(
    territory_code: str,
    indicator_code: str,
    reference_period: str,
    value: Any,
    dimensions: Optional[Dict[str, Any]] = None,
) -> Tuple[bool, List[str]]:
    errors = []

    valid, err = validate_territory_code(territory_code)
    if not valid:
        errors.append(err)

    valid, err = validate_indicator_code(indicator_code)
    if not valid:
        errors.append(err)

    valid, err = validate_period(reference_period)
    if not valid:
        errors.append(err)

    valid, err, _ = validate_numeric_value(value, indicator_code)
    if not valid:
        errors.append(err)

    if dimensions is not None and not isinstance(dimensions, dict):
        errors.append("Dimensions must be a dictionary")

    if errors:
        return False, errors

    async with SessionLocal() as session:
        from sqlalchemy import text
        territory = await session.execute(
            text("SELECT code FROM silver.territories WHERE code = :code"),
            {"code": territory_code},
        )
        if not territory.first():
            errors.append(f"Territory not found: {territory_code}")

    return len(errors) == 0, errors