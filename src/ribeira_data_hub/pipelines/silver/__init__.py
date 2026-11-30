import json
from datetime import datetime

import polars as pl

from ..context import PipelineContext
from ..exceptions import BronzeSnapshotNotFoundError, PipelineExecutionError
from ..executor import PipelineExecutor
from ..schemas import PipelineStatus


class SilverPipeline(PipelineExecutor):
    async def _execute_pipeline(self, context: PipelineContext, session):
        pipeline_code = context.pipeline_code

        if pipeline_code == "ibge-localities":
            await self._transform_localities(context, session)
        elif pipeline_code == "ibge-demography":
            await self._transform_demography(context, session)
        elif pipeline_code == "ibge-economy":
            await self._transform_economy(context, session)
        elif pipeline_code == "cadastur-ingestion":
            await self._transform_cadastur(context, session)
        else:
            raise PipelineExecutionError(
                f"Unknown pipeline for Silver transformation: {pipeline_code}",
                pipeline_code=pipeline_code,
            )

        context.run.records_processed = context.records_processed
        context.run.records_inserted = context.records_inserted
        context.run.records_updated = context.records_updated
        context.run.records_ignored = context.records_ignored
        context.run.records_invalid = context.records_invalid
        context.update_status(PipelineStatus.SUCCESS if not context.has_errors() else PipelineStatus.PARTIAL_SUCCESS)

    async def _transform_localities(self, context: PipelineContext, session):
        task_run = await self.create_task_run(session, context.run.id, "transform_localities")
        try:
            if not context.bronze_snapshot_id:
                raise BronzeSnapshotNotFoundError("No bronze snapshot ID in context")

            from sqlalchemy import text
            result = await session.execute(
                text("SELECT content FROM bronze.raw_payloads WHERE id = :id"),
                {"id": context.bronze_snapshot_id},
            )
            row = result.first()
            if not row:
                raise BronzeSnapshotNotFoundError(f"Bronze snapshot not found: {context.bronze_snapshot_id}")

            payload = row[0]
            municipalities = payload.get("data", [])

            df = pl.DataFrame(municipalities)
            df = df.rename({
                "id": "code",
                "nome": "name",
                "microrregiao": "microregion",
                "regiao-imediata": "immediate_region",
            })

            df = df.with_columns([
                pl.col("code").cast(pl.Utf8),
                pl.col("name").cast(pl.Utf8),
                pl.col("microregion").struct.field("id").cast(pl.Utf8).alias("microregion_code"),
                pl.col("microregion").struct.field("nome").cast(pl.Utf8).alias("microregion_name"),
                pl.col("microregion").struct.field("mesorregiao").struct.field("id").cast(pl.Utf8).alias("mesoregion_code"),
                pl.col("microregion").struct.field("mesorregiao").struct.field("nome").cast(pl.Utf8).alias("mesoregion_name"),
                pl.col("immediate_region").struct.field("id").cast(pl.Utf8).alias("immediate_region_code"),
                pl.col("immediate_region").struct.field("nome").cast(pl.Utf8).alias("immediate_region_name"),
                pl.col("immediate_region").struct.field("regiao-intermediaria").struct.field("id").cast(pl.Utf8).alias("intermediate_region_code"),
                pl.col("immediate_region").struct.field("regiao-intermediaria").struct.field("nome").cast(pl.Utf8).alias("intermediate_region_name"),
                pl.col("microregion").struct.field("mesorregiao").struct.field("UF").struct.field("id").cast(pl.Utf8).alias("uf_code"),
                pl.col("microregion").struct.field("mesorregiao").struct.field("UF").struct.field("sigla").cast(pl.Utf8).alias("uf"),
                pl.col("microregion").struct.field("mesorregiao").struct.field("UF").struct.field("nome").cast(pl.Utf8).alias("uf_name"),
                pl.col("microregion").struct.field("mesorregiao").struct.field("UF").struct.field("regiao").struct.field("id").cast(pl.Utf8).alias("region_code"),
                pl.col("microregion").struct.field("mesorregiao").struct.field("UF").struct.field("regiao").struct.field("nome").cast(pl.Utf8).alias("region_name"),
            ])

            territories = []
            for row in df.iter_rows(named=True):
                territories.append({
                    "code": row["code"],
                    "name": row["name"],
                    "uf": row["uf"],
                    "level": "municipality",
                    "parent_code": row.get("microregion_code"),
                })

            context.records_processed = len(territories)
            inserted = 0
            updated = 0

            for t in territories:
                existing = await session.execute(
                    text("SELECT code FROM silver.territories WHERE code = :code"),
                    {"code": t["code"]},
                )
                if existing.first():
                    await session.execute(
                        text("""
                            UPDATE silver.territories
                            SET name = :name, uf = :uf, level = :level, parent_code = :parent_code
                            WHERE code = :code
                        """),
                        t,
                    )
                    updated += 1
                else:
                    await session.execute(
                        text("""
                            INSERT INTO silver.territories (code, name, uf, level, parent_code)
                            VALUES (:code, :name, :uf, :level, :parent_code)
                        """),
                        t,
                    )
                    inserted += 1

            context.records_inserted = inserted
            context.records_updated = updated
            await self.complete_task_run(session, task_run, PipelineStatus.SUCCESS, records_processed=len(territories))
        except Exception as e:
            await self.complete_task_run(session, task_run, PipelineStatus.FAILED, error_details={"error": str(e)})
            context.add_error("transform_localities", str(e))
            raise

    async def _transform_demography(self, context: PipelineContext, session):
        task_run = await self.create_task_run(session, context.run.id, "transform_demography")
        try:
            if not context.bronze_snapshot_id:
                raise BronzeSnapshotNotFoundError("No bronze snapshot ID in context")

            from sqlalchemy import text
            result = await session.execute(
                text("SELECT content FROM bronze.raw_payloads WHERE id = :id"),
                {"id": context.bronze_snapshot_id},
            )
            row = result.first()
            if not row:
                raise BronzeSnapshotNotFoundError(f"Bronze snapshot not found: {context.bronze_snapshot_id}")

            payload = row[0]
            raw_data = payload.get("data", [])
            dataset = payload.get("dataset", "")
            period = payload.get("period", "")

            if not raw_data:
                context.add_error("transform_demography", "No data in bronze snapshot")
                await self.complete_task_run(session, task_run, PipelineStatus.SUCCESS, records_processed=0)
                return

            indicator_code = self._map_dataset_to_indicator(dataset)
            unit = self._get_indicator_unit(dataset)

            # Determine the actual period to use - if "latest", find the latest in the data
            actual_period = period
            if period == "latest" and raw_data:
                # Find the latest period from the first data item
                for item in raw_data:
                    if isinstance(item, dict) and "resultados" in item:
                        for resultado in item.get("resultados", []):
                            for serie in resultado.get("series", []):
                                serie_data = serie.get("serie", {})
                                if serie_data:
                                    # Get the latest period (max key)
                                    periods = [int(p) for p in serie_data.keys() if p.isdigit()]
                                    if periods:
                                        actual_period = str(max(periods))
                                        break
                            if actual_period != period:
                                break
                    if actual_period != period:
                        break

            observations = []
            for item in raw_data:
                if isinstance(item, dict):
                    # Handle new IBGE Agregados format: resultados -> series -> localidade/serie
                    if "resultados" in item:
                        for resultado in item.get("resultados", []):
                            for serie in resultado.get("series", []):
                                locality = serie.get("localidade", {})
                                code = locality.get("id") if isinstance(locality, dict) else None
                                serie_data = serie.get("serie", {})
                                # Get value for the actual period
                                val = serie_data.get(str(actual_period))
                                if code and val is not None and val != "":
                                    try:
                                        num_val = float(val)
                                        observations.append({
                                            "territory_code": str(code),
                                            "indicator_code": indicator_code,
                                            "reference_period": str(period),
                                            "dimensions": {},
                                            "value": num_val,
                                            "raw_value": str(val),
                                            "value_status": "valid",
                                            "unit": unit,
                                            "snapshot_id": context.bronze_snapshot_id,
                                            "run_id": context.run.id,
                                        })
                                    except (ValueError, TypeError):
                                        observations.append({
                                            "territory_code": str(code),
                                            "indicator_code": indicator_code,
                                            "reference_period": str(period),
                                            "dimensions": {},
                                            "value": None,
                                            "raw_value": str(val),
                                            "value_status": "invalid",
                                            "unit": unit,
                                            "snapshot_id": context.bronze_snapshot_id,
                                            "run_id": context.run.id,
                                        })
                                        context.records_invalid += 1
                    # Handle old format: localidade/resultado
                    elif "localidade" in item:
                        locality = item.get("localidade", {})
                        code = locality.get("id") if isinstance(locality, dict) else None
                        value = item.get("resultado", [])
                        if value and isinstance(value, list):
                            val = value[0] if value[0] is not None else None
                        if code and val is not None and val != "":
                            try:
                                num_val = float(val)
                                observations.append({
                                    "territory_code": str(code),
                                    "indicator_code": indicator_code,
                                    "reference_period": str(period),
                                    "dimensions": {},
                                    "value": num_val,
                                    "raw_value": str(val),
                                    "value_status": "valid",
                                    "unit": unit,
                                    "snapshot_id": context.bronze_snapshot_id,
                                    "run_id": context.run.id,
                                })
                            except (ValueError, TypeError):
                                observations.append({
                                    "territory_code": str(code),
                                    "indicator_code": indicator_code,
                                    "reference_period": str(period),
                                    "dimensions": {},
                                    "value": None,
                                    "raw_value": str(val),
                                    "value_status": "invalid",
                                    "unit": unit,
                                    "snapshot_id": context.bronze_snapshot_id,
                                    "run_id": context.run.id,
                                })
                                context.records_invalid += 1
                    # Handle SIDRA format: D1C/V
                    elif "D1C" in item or ("D3C" in item and "D1C" in item):
                        code = item.get("D1C")
                        val = item.get("V")
                        if code and val is not None and val != "":
                            try:
                                num_val = float(val)
                                observations.append({
                                    "territory_code": str(code),
                                    "indicator_code": indicator_code,
                                    "reference_period": str(period),
                                    "dimensions": {},
                                    "value": num_val,
                                    "raw_value": str(val),
                                    "value_status": "valid",
                                    "unit": unit,
                                    "snapshot_id": context.bronze_snapshot_id,
                                    "run_id": context.run.id,
                                })
                            except (ValueError, TypeError):
                                observations.append({
                                    "territory_code": str(code),
                                    "indicator_code": indicator_code,
                                    "reference_period": str(period),
                                    "dimensions": {},
                                    "value": None,
                                    "raw_value": str(val),
                                    "value_status": "invalid",
                                    "unit": unit,
                                    "snapshot_id": context.bronze_snapshot_id,
                                    "run_id": context.run.id,
                                })
                                context.records_invalid += 1
                    elif code:
                        observations.append({
                            "territory_code": str(code),
                            "indicator_code": indicator_code,
                            "reference_period": str(period),
                            "dimensions": {},
                            "value": None,
                            "raw_value": str(val) if val is not None else "",
                            "value_status": "missing",
                            "unit": unit,
                            "snapshot_id": context.bronze_snapshot_id,
                            "run_id": context.run.id,
                        })
                        context.records_invalid += 1

            context.records_processed = len(observations)
            inserted = 0
            updated = 0
            ignored = 0

            for obs in observations:
                existing = await session.execute(
                    text("""
                        SELECT id, value FROM silver.observations
                        WHERE territory_code = :territory_code
                        AND indicator_code = :indicator_code
                        AND reference_period = :reference_period
                        AND dimensions = :dimensions
                    """),
                    {
                        "territory_code": obs["territory_code"],
                        "indicator_code": obs["indicator_code"],
                        "reference_period": obs["reference_period"],
                        "dimensions": json.dumps(obs["dimensions"]),
                    },
                )
                row = existing.first()
                if row:
                    if row[1] != obs["value"]:
                        await session.execute(
                            text("""
                                INSERT INTO silver.observation_revisions (observation_id, previous_value, previous_raw_value, run_id)
                                VALUES (:obs_id, :prev_val, :prev_raw, :run_id)
                            """),
                            {
                                "obs_id": row[0],
                                "prev_val": row[1],
                                "prev_raw": obs["raw_value"],
                                "run_id": context.run.id,
                            },
                        )
                        await session.execute(
                            text("""
                                UPDATE silver.observations
                                SET value = :value, raw_value = :raw_value, value_status = :value_status,
                                    unit = :unit, snapshot_id = :snapshot_id, run_id = :run_id
                                WHERE id = :id
                            """),
                            {
                                "id": row[0],
                                "value": obs["value"],
                                "raw_value": obs["raw_value"],
                                "value_status": obs["value_status"],
                                "unit": obs["unit"],
                                "snapshot_id": obs["snapshot_id"],
                                "run_id": obs["run_id"],
                            },
                        )
                        updated += 1
                    else:
                        ignored += 1
                else:
                    await session.execute(
                        text("""
                            INSERT INTO silver.observations
                            (territory_code, indicator_code, reference_period, dimensions, value, raw_value, value_status, unit, snapshot_id, run_id)
                            VALUES (:territory_code, :indicator_code, :reference_period, :dimensions, :value, :raw_value, :value_status, :unit, :snapshot_id, :run_id)
                        """),
                        {
                            "territory_code": obs["territory_code"],
                            "indicator_code": obs["indicator_code"],
                            "reference_period": obs["reference_period"],
                            "dimensions": json.dumps(obs["dimensions"]),
                            "value": obs["value"],
                            "raw_value": obs["raw_value"],
                            "value_status": obs["value_status"],
                            "unit": obs["unit"],
                            "snapshot_id": obs["snapshot_id"],
                            "run_id": obs["run_id"],
                        },
                    )
                    inserted += 1

            context.records_inserted = inserted
            context.records_updated = updated
            context.records_ignored = ignored

            version = datetime.utcnow().strftime("%Y%m%d%H%M%S")
            context.silver_version = version

            await self.complete_task_run(
                session, task_run, PipelineStatus.SUCCESS,
                records_processed=context.records_processed,
                records_output=inserted + updated,
            )
        except Exception as e:
            await self.complete_task_run(session, task_run, PipelineStatus.FAILED, error_details={"error": str(e)})
            context.add_error("transform_demography", str(e))
            raise

    async def _transform_economy(self, context: PipelineContext, session):
        await self._transform_demography(context, session)

    async def _transform_census(self, context: PipelineContext, session):
        await self._transform_demography(context, session)

    async def _transform_cadastur(self, context: PipelineContext, session):
        task_run = await self.create_task_run(session, context.run.id, "transform_cadastur")
        try:
            if not context.bronze_snapshot_id:
                raise BronzeSnapshotNotFoundError("No bronze snapshot ID in context")

            from sqlalchemy import text
            result = await session.execute(
                text("SELECT content FROM bronze.raw_payloads WHERE id = :id"),
                {"id": context.bronze_snapshot_id},
            )
            row = result.first()
            if not row:
                raise BronzeSnapshotNotFoundError(f"Bronze snapshot not found: {context.bronze_snapshot_id}")

            payload = row[0]
            raw_data = payload.get("data", [])

            inserted = 0
            for item in raw_data:
                provider_key = item.get("id", item.get("codigo", ""))
                name = item.get("nome", item.get("name", ""))
                category = item.get("categoria", item.get("category", ""))
                municipality_code = item.get("municipio", {}).get("id", item.get("municipality_code", ""))
                status = item.get("status", item.get("situacao", ""))
                reference_date = item.get("data_atualizacao", item.get("reference_date", ""))

                if not provider_key or not category:
                    continue

                existing = await session.execute(
                    text("SELECT id FROM silver.tourism_providers WHERE provider_key = :pk AND category = :cat"),
                    {"pk": provider_key, "cat": category},
                )
                if existing.first():
                    await session.execute(
                        text("""
                            UPDATE silver.tourism_providers
                            SET name = :name, municipality_code = :municipality_code, status = :status, reference_date = :reference_date, run_id = :run_id
                            WHERE provider_key = :pk AND category = :cat
                        """),
                        {
                            "pk": provider_key,
                            "cat": category,
                            "name": name,
                            "municipality_code": municipality_code,
                            "status": status,
                            "reference_date": reference_date,
                            "run_id": context.run.id,
                        },
                    )
                else:
                    await session.execute(
                        text("""
                            INSERT INTO silver.tourism_providers (provider_key, name, category, municipality_code, status, reference_date, run_id)
                            VALUES (:pk, :name, :cat, :municipality_code, :status, :reference_date, :run_id)
                        """),
                        {
                            "pk": provider_key,
                            "name": name,
                            "cat": category,
                            "municipality_code": municipality_code,
                            "status": status,
                            "reference_date": reference_date,
                            "run_id": context.run.id,
                        },
                    )
                    inserted += 1

            context.records_processed = len(raw_data)
            context.records_inserted = inserted

            version = datetime.utcnow().strftime("%Y%m%d%H%M%S")
            context.silver_version = version

            await self.complete_task_run(
                session, task_run, PipelineStatus.SUCCESS,
                records_processed=context.records_processed,
                records_output=inserted,
            )
        except Exception as e:
            await self.complete_task_run(session, task_run, PipelineStatus.FAILED, error_details={"error": str(e)})
            context.add_error("transform_cadastur", str(e))
            raise

    def _map_dataset_to_indicator(self, dataset: str) -> str:
        mapping = {
            "population_estimate": "population_estimate",
            "census_population": "census_population",
            "census_territorial_area": "census_territorial_area",
            "population_density": "population_density",
            "municipality_gdp": "municipality_gdp",
            "municipality_gdp_per_capita": "municipality_gdp_per_capita",
            "agriculture_gva": "agriculture_gva",
            "industry_gva": "industry_gva",
            "services_gva": "services_gva",
            "public_administration_gva": "public_administration_gva",
        }
        return mapping.get(dataset, dataset)

    def _get_indicator_unit(self, dataset: str) -> str:
        mapping = {
            "population_estimate": "persons",
            "census_population": "persons",
            "census_territorial_area": "km2",
            "population_density": "persons/km2",
            "municipality_gdp": "BRL",
            "municipality_gdp_per_capita": "BRL",
            "agriculture_gva": "BRL",
            "industry_gva": "BRL",
            "services_gva": "BRL",
            "public_administration_gva": "BRL",
        }
        return mapping.get(dataset, "")


silver_pipeline = SilverPipeline()