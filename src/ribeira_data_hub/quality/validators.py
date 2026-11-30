import json
import re
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..core.database import SessionLocal

TERRITORY_CODE_PATTERN = re.compile(r"^\d{7}$")
PERIOD_PATTERN = re.compile(r"^\d{4}$")


def validate_territory_code(code: str) -> tuple[bool, str | None]:
    if not code:
        return False, "Territory code is required"
    if not TERRITORY_CODE_PATTERN.match(code):
        return False, f"Invalid territory code format: {code} (expected 7 digits)"
    return True, None


def validate_period(period: str) -> tuple[bool, str | None]:
    if not period:
        return False, "Period is required"
    if not PERIOD_PATTERN.match(period):
        return False, f"Invalid period format: {period} (expected YYYY)"
    year = int(period)
    if year < 1900 or year > 2100:
        return False, f"Period out of valid range: {year}"
    return True, None


def validate_numeric_value(value: Any, indicator_code: str = "") -> tuple[bool, str | None, float | None]:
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


def validate_indicator_code(code: str) -> tuple[bool, str | None]:
    if not code:
        return False, "Indicator code is required"
    known_indicators = {
        "population_estimate", "census_population", "census_territorial_area", "population_density",
        "municipality_gdp", "municipality_gdp_per_capita", "agriculture_gva", "industry_gva",
        "services_gva", "public_administration_gva",
        "registered_accommodation_providers", "registered_food_service_providers",
        "registered_travel_agencies", "registered_tourism_providers",
        "territorial_area_km2", "population_density_spatial", "compactness_index",
        "neighbor_count", "regional_group_membership",
        "population_growth_rate", "municipality_gdp_growth_rate_nominal",
        "municipality_gdp_per_capita_growth_rate_nominal",
        "accommodation_providers_per_1000_residents", "food_service_providers_per_1000_residents",
        "travel_agencies_per_1000_residents", "registered_tourism_providers_per_1000_residents",
    }
    if code not in known_indicators:
        return False, f"Unknown indicator code: {code}"
    return True, None


async def validate_observation(
    territory_code: str,
    indicator_code: str,
    reference_period: str,
    value: Any,
    dimensions: dict[str, Any] | None = None,
) -> tuple[bool, list[str]]:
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
        territory = await session.execute(
            text("SELECT code FROM silver.territories WHERE code = :code"),
            {"code": territory_code},
        )
        if not territory.first():
            errors.append(f"Territory not found: {territory_code}")

    return len(errors) == 0, errors


@dataclass
class ValidationRule:
    rule_name: str
    rule_type: str
    column_name: str | None = None
    parameters: dict[str, Any] = field(default_factory=dict)
    severity: str = "error"
    description: str = ""

    def validate(self, df: "polars.DataFrame", column: str) -> list[dict[str, Any]]:
        results = []
        if self.rule_type == "not_null":
            null_count = df[column].null_count()
            if null_count > 0:
                results.append({
                    "rule": self.rule_name,
                    "column": column,
                    "status": "failed",
                    "severity": self.severity,
                    "message": f"Column '{column}' has {null_count} null values",
                    "count": null_count,
                })
            else:
                results.append({
                    "rule": self.rule_name,
                    "column": column,
                    "status": "passed",
                    "severity": self.severity,
                    "message": f"Column '{column}' has no null values",
                    "count": 0,
                })

        elif self.rule_type == "unique":
            duplicate_count = df[column].n_unique() != df.height
            if duplicate_count:
                dup_count = df.height - df[column].n_unique()
                results.append({
                    "rule": self.rule_name,
                    "column": column,
                    "status": "failed",
                    "severity": self.severity,
                    "message": f"Column '{column}' has {dup_count} duplicate values",
                    "count": dup_count,
                })
            else:
                results.append({
                    "rule": self.rule_name,
                    "column": column,
                    "status": "passed",
                    "severity": self.severity,
                    "message": f"Column '{column}' has all unique values",
                    "count": 0,
                })

        elif self.rule_type == "range":
            min_val = self.parameters.get("min")
            max_val = self.parameters.get("max")
            if min_val is not None or max_val is not None:
                out_of_range = 0
                if min_val is not None:
                    out_of_range += df.filter(df[column] < min_val).height
                if max_val is not None:
                    out_of_range += df.filter(df[column] > max_val).height
                if out_of_range > 0:
                    results.append({
                        "rule": self.rule_name,
                        "column": column,
                        "status": "failed",
                        "severity": self.severity,
                        "message": f"Column '{column}' has {out_of_range} values outside range [{min_val}, {max_val}]",
                        "count": out_of_range,
                    })
                else:
                    results.append({
                        "rule": self.rule_name,
                        "column": column,
                        "status": "passed",
                        "severity": self.severity,
                        "message": f"Column '{column}' all values within range [{min_val}, {max_val}]",
                        "count": 0,
                    })

        elif self.rule_type == "regex":
            pattern = self.parameters.get("pattern", "")
            if pattern:
                regex = re.compile(pattern)
                non_matching = df.filter(~df[column].str.contains(pattern)).height
                if non_matching > 0:
                    results.append({
                        "rule": self.rule_name,
                        "column": column,
                        "status": "failed",
                        "severity": self.severity,
                        "message": f"Column '{column}' has {non_matching} values not matching pattern {pattern}",
                        "count": non_matching,
                    })
                else:
                    results.append({
                        "rule": self.rule_name,
                        "column": column,
                        "status": "passed",
                        "severity": self.severity,
                        "message": f"Column '{column}' all values match pattern {pattern}",
                        "count": 0,
                    })

        elif self.rule_type == "in_set":
            allowed_values = self.parameters.get("values", [])
            if allowed_values:
                invalid = df.filter(~df[column].is_in(allowed_values)).height
                if invalid > 0:
                    results.append({
                        "rule": self.rule_name,
                        "column": column,
                        "status": "failed",
                        "severity": self.severity,
                        "message": f"Column '{column}' has {invalid} values not in allowed set",
                        "count": invalid,
                    })
                else:
                    results.append({
                        "rule": self.rule_name,
                        "column": column,
                        "status": "passed",
                        "severity": self.severity,
                        "message": f"Column '{column}' all values in allowed set",
                        "count": 0,
                    })

        elif self.rule_type == "custom":
            custom_expr = self.parameters.get("expression")
            if custom_expr:
                try:
                    result_df = df.with_columns(
                        polars.when(polars.expr(custom_expr)).then(1).otherwise(0).alias("_validation_check")
                    )
                    failed = result_df.filter(polars.col("_validation_check") == 0).height
                    if failed > 0:
                        results.append({
                            "rule": self.rule_name,
                            "column": column,
                            "status": "failed",
                            "severity": self.severity,
                            "message": f"Column '{column}' custom validation failed for {failed} rows",
                            "count": failed,
                        })
                    else:
                        results.append({
                            "rule": self.rule_name,
                            "column": column,
                            "status": "passed",
                            "severity": self.severity,
                            "message": f"Column '{column}' custom validation passed",
                            "count": 0,
                        })
                except Exception as e:
                    results.append({
                        "rule": self.rule_name,
                        "column": column,
                        "status": "error",
                        "severity": "error",
                        "message": f"Custom validation error: {e}",
                        "count": -1,
                    })

        return results


@dataclass
class DataContract:
    name: str
    version: str
    schema: dict[str, Any]
    dataset_code: str | None = None
    layer: str | None = None
    description: str = ""
    rules: list[ValidationRule] = field(default_factory=list)

    def validate(self, data: list[dict[str, Any]]) -> dict[str, Any]:
        import polars as pl

        df = pl.DataFrame(data)
        all_results = []

        for rule in self.rules:
            column = rule.column_name
            if column and column in df.columns:
                results = rule.validate(df, column)
                all_results.extend(results)

        passed = sum(1 for r in all_results if r["status"] == "passed")
        failed = sum(1 for r in all_results if r["status"] == "failed")
        warnings = sum(1 for r in all_results if r["severity"] == "warning" and r["status"] == "failed")
        errors = sum(1 for r in all_results if r["severity"] == "error" and r["status"] == "failed")

        return {
            "contract_name": self.name,
            "contract_version": self.version,
            "total_records": df.height,
            "total_rules": len(all_results),
            "passed_rules": passed,
            "failed_rules": failed,
            "warning_rules": warnings,
            "error_rules": errors,
            "results": all_results,
            "overall_status": "success" if errors == 0 else "failed",
            "validated_at": datetime.utcnow().isoformat(),
        }


async def get_data_contracts(enabled_only: bool = True) -> list[DataContract]:
    contracts = []
    async with SessionLocal() as session:
        query = "SELECT * FROM quality.data_contracts"
        if enabled_only:
            query += " WHERE enabled = true"
        query += " ORDER BY name, version"
        result = await session.execute(text(query))
        for row in result:
            contract = DataContract(
                name=row.name,
                version=row.version,
                schema=row.schema,
                dataset_code=row.dataset_code,
                layer=row.layer,
                description=row.description,
            )
            rule_result = await session.execute(
                text("SELECT * FROM quality.validation_rules WHERE contract_id = :cid AND enabled = true ORDER BY rule_name"),
                {"cid": row.id},
            )
            for rule_row in rule_result:
                rule = ValidationRule(
                    rule_name=rule_row.rule_name,
                    rule_type=rule_row.rule_type,
                    column_name=rule_row.column_name,
                    parameters=rule_row.parameters,
                    severity=rule_row.severity,
                    description=rule_row.description,
                )
                contract.rules.append(rule)
            contracts.append(contract)
    return contracts


async def save_validation_result(
    contract_id: int,
    pipeline_run_id: int | None,
    dataset_code: str,
    layer: str,
    territory_codes: list[str],
    reference_period: str | None,
    total_records: int,
    passed_records: int,
    failed_records: int,
    warning_records: int,
    results: list[dict[str, Any]],
    status: str,
    execution_time_ms: int,
) -> int:
    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                INSERT INTO quality.validation_results
                (contract_id, pipeline_run_id, dataset_code, layer, territory_codes, reference_period,
                 total_records, passed_records, failed_records, warning_records, results, status, execution_time_ms)
                VALUES (:cid, :pid, :dataset, :layer, :territories, :period,
                        :total, :passed, :failed, :warning, :results, :status, :time_ms)
                RETURNING id
            """),
            {
                "cid": contract_id,
                "pid": pipeline_run_id,
                "dataset": dataset_code,
                "layer": layer,
                "territories": json.dumps(territory_codes),
                "period": reference_period,
                "total": total_records,
                "passed": passed_records,
                "failed": failed_records,
                "warning": warning_records,
                "results": json.dumps(results),
                "status": status,
                "time_ms": execution_time_ms,
            },
        )
        await session.commit()
        return result.scalar()


async def record_data_quality_metric(
    dataset_code: str,
    territory_code: str | None,
    indicator_code: str | None,
    metric_name: str,
    metric_value: float,
    threshold_value: float | None = None,
    threshold_type: str | None = None,
    status: str = "ok",
    reference_period: str | None = None,
) -> None:
    async with SessionLocal() as session:
        await session.execute(
            text("""
                INSERT INTO quality.data_quality_metrics
                (dataset_code, territory_code, indicator_code, metric_name, metric_value,
                 threshold_value, threshold_type, status, reference_period)
                VALUES (:dataset, :territory, :indicator, :metric_name, :metric_value,
                        :threshold, :threshold_type, :status, :period)
            """),
            {
                "dataset": dataset_code,
                "territory": territory_code,
                "indicator": indicator_code,
                "metric_name": metric_name,
                "metric_value": metric_value,
                "threshold": threshold_value,
                "threshold_type": threshold_type,
                "status": status,
                "period": reference_period,
            },
        )
        await session.commit()