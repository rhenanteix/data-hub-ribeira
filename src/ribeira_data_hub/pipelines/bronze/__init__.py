import json
from datetime import datetime
from typing import Any

from ...catalog.datasets import DATASETS
from ...connectors.cadastur import CadasturConnector
from ...connectors.ibge import (
    VARIABLE_MAPPING,
    IBGECensusConnector,
    IBGEConnector,
    IBGEDemographyConnector,
    IBGEEconomyConnector,
    IBGEGeoConnector,
)
from ...storage.checksum import calculate_sha256
from ..context import PipelineContext
from ..exceptions import PipelineExecutionError
from ..executor import PipelineExecutor
from ..schemas import PipelineStatus


class BronzePipeline(PipelineExecutor):
    async def _execute_pipeline(self, context: PipelineContext, session):
        pipeline_code = context.pipeline_code

        print(f"DEBUG: _execute_pipeline called with pipeline_code={pipeline_code}")

        if pipeline_code == "ibge-localities":
            print("DEBUG: Calling _collect_ibge_localities")
            await self._collect_ibge_localities(context, session)
        elif pipeline_code == "ibge-demography":
            await self._collect_ibge_demography(context, session)
        elif pipeline_code == "ibge-census":
            await self._collect_ibge_census(context, session)
        elif pipeline_code == "ibge-economy":
            await self._collect_ibge_economy(context, session)
        elif pipeline_code == "ibge-geospatial":
            await self._collect_ibge_geospatial(context, session)
        elif pipeline_code == "cadastur-ingestion":
            await self._collect_cadastur(context, session)
        else:
            raise PipelineExecutionError(
                f"Unknown pipeline for Bronze collection: {pipeline_code}",
                pipeline_code=pipeline_code,
            )

        print(f"DEBUG: After collection, context.records_received={context.records_received}")
        context.run.records_received = context.records_received
        context.run.bytes_downloaded = context.bytes_downloaded
        context.update_status(PipelineStatus.SUCCESS if not context.has_errors() else PipelineStatus.PARTIAL_SUCCESS)
        print(f"DEBUG: After update_status, context.run.status={context.run.status}")

    async def _collect_ibge_localities(self, context: PipelineContext, session):
        task_run = await self.create_task_run(session, context.run.id, "collect_municipalities")
        try:
            connector = IBGEConnector()
            all_municipalities = []
            for state_code in [35]:
                data, url, params = await connector.municipalities_by_state(state_code)
                all_municipalities.extend(data)
                context.records_received += len(data)
                context.bytes_downloaded += len(json.dumps(data, ensure_ascii=False).encode())

            payload = {
                "source": "ibge_localidades",
                "dataset": "municipalities",
                "data": all_municipalities,
                "collected_at": datetime.utcnow().isoformat(),
                "parameters": {"states": [35]},
            }

            await self._store_bronze_snapshot(context, session, payload, "ibge", "municipalities", "state=35")
            await self.complete_task_run(session, task_run, PipelineStatus.SUCCESS, records_processed=len(all_municipalities))
        except Exception as e:
            await self.complete_task_run(session, task_run, PipelineStatus.FAILED, error_details={"error": str(e)})
            context.add_error("collect_municipalities", str(e))
            raise

    async def _collect_ibge_demography(self, context: PipelineContext, session):
        task_run = await self.create_task_run(session, context.run.id, "collect_demography")
        try:
            connector = IBGEDemographyConnector()
            dataset_codes = context.pipeline_config.datasets

            for dataset_code in dataset_codes:
                dataset_info = next((d for d in DATASETS if d["code"] == dataset_code), None)
                if not dataset_info:
                    context.add_error("collect_demography", f"Dataset not found: {dataset_code}")
                    continue

                external_id = dataset_info["external_id"]
                variable_code = self._get_variable_code(dataset_code)

                period = context.reference_period or "latest"
                policy_str = "latest" if period == "latest" else "exact"

                data = await connector.collect(
                    dataset_code=dataset_code,
                    period=period,
                    municipalities=context.territory_codes,
                )

                if isinstance(data, dict) and "error" in data:
                    context.add_error("collect_demography", data["error"])
                    continue

                context.records_received += len(data) if isinstance(data, list) else 1
                context.bytes_downloaded += len(json.dumps(data, ensure_ascii=False).encode())

                payload = {
                    "source": "ibge_agregados",
                    "dataset": dataset_code,
                    "external_id": external_id,
                    "variable": variable_code,
                    "period": period,
                    "data": data,
                    "collected_at": datetime.utcnow().isoformat(),
                    "parameters": {"policy": policy_str},
                }

                await self._store_bronze_snapshot(
                    context, session, payload, "ibge", dataset_code, f"period={period}"
                )

            await self.complete_task_run(session, task_run, PipelineStatus.SUCCESS, records_processed=context.records_received)
        except Exception as e:
            await self.complete_task_run(session, task_run, PipelineStatus.FAILED, error_details={"error": str(e)})
            context.add_error("collect_demography", str(e))
            raise

    async def _collect_ibge_census(self, context: PipelineContext, session):
        task_run = await self.create_task_run(session, context.run.id, "collect_census")
        try:
            connector = IBGECensusConnector()
            dataset_codes = context.pipeline_config.datasets

            for dataset_code in dataset_codes:
                dataset_info = next((d for d in DATASETS if d["code"] == dataset_code), None)
                if not dataset_info:
                    context.add_error("collect_census", f"Dataset not found: {dataset_code}")
                    continue

                external_id = dataset_info["external_id"]
                variable_code = self._get_variable_code(dataset_code)

                period = context.reference_period or "2022"
                policy_str = "exact"

                data = await connector.collect(
                    dataset_code=dataset_code,
                    period=period,
                    municipalities=context.territory_codes,
                )

                if isinstance(data, dict) and "error" in data:
                    context.add_error("collect_census", data["error"])
                    continue

                context.records_received += len(data) if isinstance(data, list) else 1
                context.bytes_downloaded += len(json.dumps(data, ensure_ascii=False).encode())

                payload = {
                    "source": "ibge_agregados",
                    "dataset": dataset_code,
                    "external_id": external_id,
                    "variable": variable_code,
                    "period": period,
                    "data": data,
                    "collected_at": datetime.utcnow().isoformat(),
                    "parameters": {"policy": policy_str},
                }

                await self._store_bronze_snapshot(
                    context, session, payload, "ibge", dataset_code, f"period={period}"
                )

            await self.complete_task_run(session, task_run, PipelineStatus.SUCCESS, records_processed=context.records_received)
        except Exception as e:
            await self.complete_task_run(session, task_run, PipelineStatus.FAILED, error_details={"error": str(e)})
            context.add_error("collect_census", str(e))
            raise

    async def _collect_ibge_economy(self, context: PipelineContext, session):
        task_run = await self.create_task_run(session, context.run.id, "collect_economy")
        try:
            connector = IBGEEconomyConnector()
            dataset_codes = context.pipeline_config.datasets

            for dataset_code in dataset_codes:
                dataset_info = next((d for d in DATASETS if d["code"] == dataset_code), None)
                if not dataset_info:
                    context.add_error("collect_economy", f"Dataset not found: {dataset_code}")
                    continue

                external_id = dataset_info["external_id"]
                variable_code = self._get_variable_code(dataset_code)

                period = context.reference_period or "latest"
                policy_str = "latest" if period == "latest" else "exact"

                data = await connector.collect(
                    dataset_code=dataset_code,
                    period=period,
                    municipalities=context.territory_codes,
                )

                if isinstance(data, dict) and "error" in data:
                    context.add_error("collect_economy", data["error"])
                    continue

                context.records_received += len(data) if isinstance(data, list) else 1
                context.bytes_downloaded += len(json.dumps(data, ensure_ascii=False).encode())

                payload = {
                    "source": "ibge_agregados",
                    "dataset": dataset_code,
                    "external_id": external_id,
                    "variable": variable_code,
                    "period": period,
                    "data": data,
                    "collected_at": datetime.utcnow().isoformat(),
                    "parameters": {"policy": policy_str},
                }

                await self._store_bronze_snapshot(
                    context, session, payload, "ibge", dataset_code, f"period={period}"
                )

            await self.complete_task_run(session, task_run, PipelineStatus.SUCCESS, records_processed=context.records_received)
        except Exception as e:
            await self.complete_task_run(session, task_run, PipelineStatus.FAILED, error_details={"error": str(e)})
            context.add_error("collect_economy", str(e))
            raise

    async def _collect_cadastur(self, context: PipelineContext, session):
        task_run = await self.create_task_run(session, context.run.id, "collect_cadastur")
        try:
            connector = CadasturConnector()
            data = await connector.collect(state="SP", categories=context.pipeline_config.datasets)
            context.records_received += len(data) if isinstance(data, list) else 1
            context.bytes_downloaded += len(json.dumps(data, ensure_ascii=False).encode())

            payload = {
                "source": "cadastur",
                "datasets": context.pipeline_config.datasets,
                "data": data,
                "collected_at": datetime.utcnow().isoformat(),
                "parameters": {"state": "SP"},
            }

            await self._store_bronze_snapshot(context, session, payload, "cadastur", "tourism_providers", "state=SP")
            await self.complete_task_run(session, task_run, PipelineStatus.SUCCESS, records_processed=len(data))
        except Exception as e:
            await self.complete_task_run(session, task_run, PipelineStatus.FAILED, error_details={"error": str(e)})
            context.add_error("collect_cadastur", str(e))
            raise

    async def _collect_ibge_geospatial(self, context: PipelineContext, session):
        task_run = await self.create_task_run(session, context.run.id, "collect_geospatial")
        try:
            connector = IBGEGeoConnector()
            dataset_codes = context.pipeline_config.datasets

            for dataset_code in dataset_codes:
                if dataset_code == "municipality_geometries":
                    data = await connector.fetch_geometries(35, "municipality")
                    partition = "municipality_geometries"
                elif dataset_code == "immediate_regions":
                    data = await connector.fetch_regional_groups(35, "immediate")
                    partition = "immediate_regions"
                elif dataset_code == "intermediate_regions":
                    data = await connector.fetch_regional_groups(35, "intermediate")
                    partition = "intermediate_regions"
                elif dataset_code == "microregions":
                    data = await connector.fetch_regional_groups(35, "micro")
                    partition = "microregions"
                elif dataset_code == "mesoregions":
                    data = await connector.fetch_regional_groups(35, "meso")
                    partition = "mesoregions"
                else:
                    context.add_error("collect_geospatial", f"Unknown geospatial dataset: {dataset_code}")
                    continue

                context.records_received += len(data.get("features", [])) if isinstance(data, dict) else 1
                context.bytes_downloaded += len(json.dumps(data, ensure_ascii=False).encode())

                payload = {
                    "source": "ibge_localidades",
                    "dataset": dataset_code,
                    "data": data,
                    "collected_at": datetime.utcnow().isoformat(),
                    "parameters": {"state": 35, "level": dataset_code},
                }

                await self._store_bronze_snapshot(
                    context, session, payload, "ibge", dataset_code, f"level={partition}"
                )

            await self.complete_task_run(session, task_run, PipelineStatus.SUCCESS, records_processed=context.records_received)
        except Exception as e:
            await self.complete_task_run(session, task_run, PipelineStatus.FAILED, error_details={"error": str(e)})
            context.add_error("collect_geospatial", str(e))
            raise

    def _get_variable_code(self, dataset_code: str) -> str:
        for _ext_id, mapping in VARIABLE_MAPPING.items():
            if dataset_code in mapping:
                return mapping[dataset_code]
        return "0"

    async def _store_bronze_snapshot(
        self,
        context: PipelineContext,
        session,
        payload: dict[str, Any],
        source: str,
        dataset: str,
        partition: str,
    ):
        content = json.dumps(payload, ensure_ascii=False).encode()
        checksum = calculate_sha256(content)
        extension = "json"

        object_key = self.storage.build_bronze_key(source, dataset, partition, checksum, extension)

        if await self.storage.exists(object_key):
            existing = await self.storage.head_object(object_key)
            if existing and existing.checksum == checksum:
                context.bronze_object_key = object_key
                context.bronze_checksum = checksum
                context.metadata["deduplicated"] = True
                return

        await self.storage.put_object(
            key=object_key,
            data=content,
            content_type="application/json",
            metadata={
                "source": source,
                "dataset": dataset,
                "partition": partition,
                "pipeline": context.pipeline_code,
                "run_id": str(context.run.id),
                "checksum": checksum,
            },
        )

        context.bronze_object_key = object_key
        context.bronze_checksum = checksum
        context.metadata["deduplicated"] = False

        from sqlalchemy import text
        await session.execute(
            text("""
                INSERT INTO bronze.raw_payloads (run_id, url, params, content, collected_at, checksum)
                VALUES (:run_id, :url, :params, :content, :collected_at, :checksum)
                RETURNING id
            """),
            {
                "run_id": context.run.id,
                "url": payload.get("parameters", {}).get("url", ""),
                "params": json.dumps(payload.get("parameters", {})),
                "content": json.dumps(payload),
                "collected_at": datetime.utcnow(),
                "checksum": checksum,
            },
        )
        result = await session.execute(text("SELECT LASTVAL()"))
        context.bronze_snapshot_id = result.scalar()


bronze_pipeline = BronzePipeline()