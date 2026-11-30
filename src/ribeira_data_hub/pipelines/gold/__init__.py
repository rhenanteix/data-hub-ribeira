import json
from datetime import datetime

from ..executor import PipelineExecutor
from ..context import PipelineContext
from ..schemas import PipelineStatus
from ..exceptions import PipelineExecutionError


class GoldPipeline(PipelineExecutor):
    async def _execute_pipeline(self, context: PipelineContext, session):
        pipeline_code = context.pipeline_code
        config = context.pipeline_config

        if pipeline_code == "gold-consolidation":
            await self._consolidate_gold(context, session)
        else:
            raise PipelineExecutionError(
                f"Unknown pipeline for Gold consolidation: {pipeline_code}",
                pipeline_code=pipeline_code,
            )

        context.update_status(PipelineStatus.SUCCESS if not context.has_errors() else PipelineStatus.PARTIAL_SUCCESS)

    async def _consolidate_gold(self, context: PipelineContext, session):
        task_run = await self.create_task_run(session, context.run.id, "consolidate_municipality_summary")
        try:
            await self._build_municipality_summaries(context, session)
            await self._build_derived_indicators(context, session)
            await self._build_territorial_comparisons(context, session)

            version = datetime.utcnow().strftime("%Y%m%d%H%M%S")
            context.gold_version = version

            await self.complete_task_run(
                session, task_run, PipelineStatus.SUCCESS,
                records_processed=context.records_processed,
                records_output=context.records_inserted,
            )
        except Exception as e:
            await self.complete_task_run(session, task_run, PipelineStatus.FAILED, error_details={"error": str(e)})
            context.add_error("consolidate_gold", str(e))
            raise

    async def _build_municipality_summaries(self, context: PipelineContext, session):
        from sqlalchemy import text

        territory_codes = context.territory_codes or ["3542602", "3514809"]

        for code in territory_codes:
            territory = await session.execute(
                text("SELECT * FROM silver.territories WHERE code = :code"),
                {"code": code},
            )
            t = territory.first()
            if not t:
                continue

            observations = await session.execute(
                text("""
                    SELECT o.*, i.code as indicator_code, i.unit, i.frequency
                    FROM silver.observations o
                    JOIN catalog.indicator_definitions i ON i.code = o.indicator_code
                    WHERE o.territory_code = :code
                    ORDER BY o.reference_period
                """),
                {"code": code},
            )

            summary = {
                "territory_code": code,
                "territory_name": t.name,
                "uf": t.uf,
                "indicators": [],
                "generated_at": datetime.utcnow().isoformat(),
                "version": context.gold_version or datetime.utcnow().strftime("%Y%m%d%H%M%S"),
            }

            for row in observations:
                summary["indicators"].append({
                    "indicator_code": row.indicator_code,
                    "reference_period": row.reference_period,
                    "value": float(row.value) if row.value is not None else None,
                    "raw_value": row.raw_value,
                    "value_status": row.value_status,
                    "unit": row.unit,
                    "frequency": row.frequency,
                })

            context.records_processed += 1
            context.records_inserted += 1

    async def _build_derived_indicators(self, context: PipelineContext, session):

        territory_codes = context.territory_codes or ["3542602", "3514809"]

        for code in territory_codes:
            await self._calculate_population_growth_rate(context, session, code)
            await self._calculate_gdp_growth_rates(context, session, code)
            await self._calculate_tourism_indicators(context, session, code)

    async def _calculate_population_growth_rate(self, context: PipelineContext, session, territory_code: str):
        from sqlalchemy import text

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
                        "source": json.dumps({"latest": latest_year, "previous": prev_year}),
                        "gen": datetime.utcnow(),
                        "ver": context.gold_version or datetime.utcnow().strftime("%Y%m%d%H%M%S"),
                    },
                )
                context.records_inserted += 1

    async def _calculate_gdp_growth_rates(self, context: PipelineContext, session, territory_code: str):
        from sqlalchemy import text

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
                            "source": json.dumps({"latest": latest_year, "previous": prev_year}),
                            "gen": datetime.utcnow(),
                            "ver": context.gold_version or datetime.utcnow().strftime("%Y%m%d%H%M%S"),
                        },
                    )
                    context.records_inserted += 1

    async def _calculate_tourism_indicators(self, context: PipelineContext, session, territory_code: str):
        from sqlalchemy import text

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
                        "source": json.dumps({"provider_count": count, "population": population}),
                        "gen": datetime.utcnow(),
                        "ver": context.gold_version or datetime.utcnow().strftime("%Y%m%d%H%M%S"),
                    },
                )
                context.records_inserted += 1

    async def _build_territorial_comparisons(self, context: PipelineContext, session):
        pass


gold_pipeline = GoldPipeline()