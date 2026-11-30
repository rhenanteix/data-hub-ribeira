import json
from datetime import datetime

from ..context import PipelineContext
from ..exceptions import PipelineExecutionError
from ..executor import PipelineExecutor
from ..schemas import PipelineStatus


class GoldPipeline(PipelineExecutor):
    async def _execute_pipeline(self, context: PipelineContext, session):
        pipeline_code = context.pipeline_code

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
            await self._build_spatial_indicators(context, session)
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

    async def _build_spatial_indicators(self, context: PipelineContext, session):
        from sqlalchemy import text

        territory_codes = context.territory_codes or ["3542602", "3514809"]

        for code in territory_codes:
            await self._calculate_territorial_area(context, session, code)
            await self._calculate_population_density_spatial(context, session, code)
            await self._calculate_compactness_index(context, session, code)
            await self._calculate_neighbor_count(context, session, code)
            await self._calculate_regional_accessibility(context, session, code)

    async def _calculate_territorial_area(self, context: PipelineContext, session, territory_code: str):
        from sqlalchemy import text

        result = await session.execute(
            text("SELECT area_km2 FROM silver.municipality_geometries WHERE territory_code = :code"),
            {"code": territory_code},
        )
        row = result.first()
        if row and row[0]:
            area = float(row[0])
            await session.execute(
                text("""
                    INSERT INTO gold.spatial_indicators
                    (territory_code, indicator_code, reference_period, value, unit, methodology, source_periods, generated_at, version)
                    VALUES (:code, 'territorial_area_km2', :period, :value, 'km2', 'Area calculated from municipal geometry (SIRGAS 2000)', :source, :gen, :ver)
                    ON CONFLICT (territory_code, indicator_code, reference_period) DO UPDATE SET
                        value = EXCLUDED.value,
                        methodology = EXCLUDED.methodology,
                        source_periods = EXCLUDED.source_periods,
                        generated_at = EXCLUDED.generated_at,
                        version = EXCLUDED.version
                """),
                {
                    "code": territory_code,
                    "period": str(datetime.utcnow().year),
                    "value": area,
                    "source": json.dumps({"source": "IBGE municipal mesh"}),
                    "gen": datetime.utcnow(),
                    "ver": context.gold_version or datetime.utcnow().strftime("%Y%m%d%H%M%S"),
                },
            )
            context.records_inserted += 1

    async def _calculate_population_density_spatial(self, context: PipelineContext, session, territory_code: str):
        from sqlalchemy import text

        pop_result = await session.execute(
            text("""
                SELECT value FROM silver.observations
                WHERE territory_code = :code AND indicator_code = 'population_estimate'
                ORDER BY reference_period DESC LIMIT 1
            """),
            {"code": territory_code},
        )
        pop_row = pop_result.first()
        population = float(pop_row.value) if pop_row and pop_row.value else None

        area_result = await session.execute(
            text("SELECT area_km2 FROM silver.municipality_geometries WHERE territory_code = :code"),
            {"code": territory_code},
        )
        area_row = area_result.first()
        area = float(area_row[0]) if area_row and area_row[0] else None

        if population and area and area > 0:
            density = population / area
            await session.execute(
                text("""
                    INSERT INTO gold.spatial_indicators
                    (territory_code, indicator_code, reference_period, value, unit, methodology, source_periods, generated_at, version)
                    VALUES (:code, 'population_density_spatial', :period, :value, 'persons/km2', 'Population / spatial area from geometry', :source, :gen, :ver)
                    ON CONFLICT (territory_code, indicator_code, reference_period) DO UPDATE SET
                        value = EXCLUDED.value,
                        methodology = EXCLUDED.methodology,
                        source_periods = EXCLUDED.source_periods,
                        generated_at = EXCLUDED.generated_at,
                        version = EXCLUDED.version
                """),
                {
                    "code": territory_code,
                    "period": str(datetime.utcnow().year),
                    "value": density,
                    "source": json.dumps({"population": population, "area_km2": area}),
                    "gen": datetime.utcnow(),
                    "ver": context.gold_version or datetime.utcnow().strftime("%Y%m%d%H%M%S"),
                },
            )
            context.records_inserted += 1

    async def _calculate_compactness_index(self, context: PipelineContext, session, territory_code: str):
        from sqlalchemy import text

        result = await session.execute(
            text("""
                SELECT ST_Area(geometry::geography) / 1000000.0 as area,
                       ST_Length(ST_ExteriorRing(geometry)::geography) / 1000.0 as perimeter
                FROM silver.municipality_geometries WHERE territory_code = :code
            """),
            {"code": territory_code},
        )
        row = result.first()
        if row and row[0] and row[1] and row[1] > 0:
            # Polsby-Popper compactness: 4π * Area / Perimeter^2
            compactness = (4 * 3.14159 * row[0]) / (row[1] ** 2)
            await session.execute(
                text("""
                    INSERT INTO gold.spatial_indicators
                    (territory_code, indicator_code, reference_period, value, unit, methodology, source_periods, generated_at, version)
                    VALUES (:code, 'compactness_index', :period, :value, 'index', 'Polsby-Popper compactness (4πA/P²)', :source, :gen, :ver)
                    ON CONFLICT (territory_code, indicator_code, reference_period) DO UPDATE SET
                        value = EXCLUDED.value,
                        methodology = EXCLUDED.methodology,
                        source_periods = EXCLUDED.source_periods,
                        generated_at = EXCLUDED.generated_at,
                        version = EXCLUDED.version
                """),
                {
                    "code": territory_code,
                    "period": str(datetime.utcnow().year),
                    "value": compactness,
                    "source": json.dumps({"area_km2": row[0], "perimeter_km": row[1]}),
                    "gen": datetime.utcnow(),
                    "ver": context.gold_version or datetime.utcnow().strftime("%Y%m%d%H%M%S"),
                },
            )
            context.records_inserted += 1

    async def _calculate_neighbor_count(self, context: PipelineContext, session, territory_code: str):
        from sqlalchemy import text

        result = await session.execute(
            text("SELECT COUNT(*) FROM silver.territory_adjacency WHERE territory_code = :code"),
            {"code": territory_code},
        )
        row = result.first()
        count = row[0] if row else 0

        if count > 0:
            await session.execute(
                text("""
                    INSERT INTO gold.spatial_indicators
                    (territory_code, indicator_code, reference_period, value, unit, methodology, source_periods, generated_at, version)
                    VALUES (:code, 'neighbor_count', :period, :value, 'count', 'Number of adjacent municipalities sharing a border', :source, :gen, :ver)
                    ON CONFLICT (territory_code, indicator_code, reference_period) DO UPDATE SET
                        value = EXCLUDED.value,
                        methodology = EXCLUDED.methodology,
                        source_periods = EXCLUDED.source_periods,
                        generated_at = EXCLUDED.generated_at,
                        version = EXCLUDED.version
                """),
                {
                    "code": territory_code,
                    "period": str(datetime.utcnow().year),
                    "value": float(count),
                    "source": json.dumps({"source": "IBGE municipal adjacency"}),
                    "gen": datetime.utcnow(),
                    "ver": context.gold_version or datetime.utcnow().strftime("%Y%m%d%H%M%S"),
                },
            )
            context.records_inserted += 1

    async def _calculate_regional_accessibility(self, context: PipelineContext, session, territory_code: str):
        from sqlalchemy import text

        # Check membership in regional groups
        result = await session.execute(
            text("""
                SELECT rg.level, rg.name
                FROM silver.regional_groups rg
                WHERE :code = ANY(rg.member_codes::text[])
            """),
            {"code": territory_code},
        )
        regions = [{"level": r[0], "name": r[1]} for r in result]

        if regions:
            await session.execute(
                text("""
                    INSERT INTO gold.spatial_indicators
                    (territory_code, indicator_code, reference_period, value, unit, methodology, source_periods, generated_at, version)
                    VALUES (:code, 'regional_group_membership', :period, :value, 'count', 'Number of regional groups the municipality belongs to', :source, :gen, :ver)
                    ON CONFLICT (territory_code, indicator_code, reference_period) DO UPDATE SET
                        value = EXCLUDED.value,
                        methodology = EXCLUDED.methodology,
                        source_periods = EXCLUDED.source_periods,
                        generated_at = EXCLUDED.generated_at,
                        version = EXCLUDED.version
                """),
                {
                    "code": territory_code,
                    "period": str(datetime.utcnow().year),
                    "value": float(len(regions)),
                    "source": json.dumps({"regions": regions}),
                    "gen": datetime.utcnow(),
                    "ver": context.gold_version or datetime.utcnow().strftime("%Y%m%d%H%M%S"),
                },
            )
            context.records_inserted += 1


gold_pipeline = GoldPipeline()