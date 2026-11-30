import httpx
import io
import zipfile
import openpyxl
from typing import Optional
from datetime import datetime

from ribeira_data_hub.core.config import settings
from ribeira_data_hub.connectors.http_client import build_client, get_json, get_content
from ribeira_data_hub.connectors.registry.base import Connector, ConnectorConfig
from ribeira_data_hub.connectors.registry.registry import register


class INMETConnector(Connector):
    config = ConnectorConfig(
        connector_id="inmet_weather",
        name="INMET Weather Data",
        source="Instituto Nacional de Meteorologia",
        kind="api",
        base_url="https://apitempo.inmet.gov.br",
        auth_type="none",
        supported_datasets=[
            "automatic_stations",
            "conventional_stations",
            "historical_daily",
            "historical_hourly",
            "forecast",
            "alerts"
        ],
        discovery_strategy={
            "method": "inmet_api_discovery",
            "endpoints": {
                "stations": "/estacoes",
                "station_data": "/estacao/{code}",
                "historical": "/historico/{code}",
                "forecast": "/previsao/{code}"
            }
        },
        download_strategy={
            "method": "inmet_direct_download",
            "endpoints": {
                "daily": "/historico/diario/{code}/{year}/{month}",
                "hourly": "/historico/horario/{code}/{year}/{month}"
            }
        },
        parsing_strategy={
            "json": {"engine": "polars"},
            "csv": {"encoding": "utf-8", "sep": ",", "engine": "polars"},
            "xlsx": {"engine": "openpyxl"},
            "zip": {"extract": True, "parse_nested": True}
        },
        transformation_strategy={
            "municipality_code_field": "CD_MUNICIPIO",
            "station_code_field": "CD_ESTACAO",
            "year_field": "ANO",
            "month_field": "MES",
            "day_field": "DIA",
            "value_fields": ["TEM_INS", "TEM_MAX", "TEM_MIN", "UMD_INS", "UMD_MAX", "UMD_MIN", "PRE_INS", "VEN_VEL", "VEN_DIR", "RAD_GLO", "CHUVA"],
            "unit_mapping": {"TEM_INS": "Celsius", "TEM_MAX": "Celsius", "TEM_MIN": "Celsius", "UMD_INS": "percent", "UMD_MAX": "percent", "UMD_MIN": "percent", "PRE_INS": "hPa", "VEN_VEL": "m/s", "VEN_DIR": "degrees", "RAD_GLO": "W/m2", "CHUVA": "mm"}
        },
        validation_strategy={
            "required_fields": ["CD_ESTACAO", "ANO", "MES"],
            "year_range": [1960, 2030],
            "month_range": [1, 12],
            "day_range": [1, 31]
        },
        publication_strategy={
            "target_schema": "domain",
            "target_table": "weather_inmet",
            "upsert_keys": ["municipality_code", "year", "month", "day", "indicator_code", "station_code"]
        },
        rate_limit_rpm=60,
        timeout_seconds=120,
        retry_policy={"max_retries": 3, "retry_delay_seconds": 60, "exponential_backoff": True},
        license="CC-BY 4.0",
        metadata={
            "description": "INMET - Instituto Nacional de Meteorologia weather station data",
            "documentation_url": "https://portal.inmet.gov.br/dadosabertos"
        }
    )

    def __init__(self):
        self._client = None

    async def health(self) -> bool:
        try:
            async with httpx.AsyncClient(timeout=10) as c:
                r = await c.get(f"{self.config.base_url}/estacoes")
                return r.status_code == 200
        except Exception:
            return False

    async def discover_metadata(self) -> dict:
        async with build_client() as c:
            data, _ = await get_json(c, f"{self.config.base_url}/estacoes")
        return {"stations": data, "count": len(data) if isinstance(data, list) else 0}

    async def collect(self, **kwargs) -> list[dict]:
        dataset_code = kwargs.get("dataset_code", "historical_daily")
        year = kwargs.get("year", datetime.now().year)
        month = kwargs.get("month", datetime.now().month)
        station_codes = kwargs.get("stations", [])
        municipality_codes = kwargs.get("municipalities", [])

        if municipality_codes:
            stations = await self._get_stations_by_municipality(municipality_codes)
            station_codes = [s["CD_ESTACAO"] for s in stations]

        results = []
        for station_code in station_codes:
            file_info = await self.download_resource(
                {"download_url": f"{self.config.base_url}/historico/diario/{station_code}/{year}/{month:02d}"},
                f"/tmp/inmet_{station_code}_{year}_{month:02d}.json"
            )
            if file_info.get("success"):
                parsed = await self.parse_resource(file_info["file_path"], {"format": "json"})
                for row in parsed:
                    row["station_code"] = station_code
                transformed = await self.transform_data(parsed, {"external_id": dataset_code})
                validated, errors = await self.validate_data(transformed, {"external_id": dataset_code})
                if validated:
                    results.extend(transformed)

        return results

    async def discover_datasets(self) -> list[dict]:
        return [
            {"external_id": "automatic_stations", "name": "Automatic Stations", "description": "Estações Meteorológicas Automáticas (EMA)"},
            {"external_id": "conventional_stations", "name": "Conventional Stations", "description": "Estações Meteorológicas Convencionais (EMC)"},
            {"external_id": "historical_daily", "name": "Historical Daily", "description": "Dados Históricos Diários"},
            {"external_id": "historical_hourly", "name": "Historical Hourly", "description": "Dados Históricos Horários"},
            {"external_id": "forecast", "name": "Weather Forecast", "description": "Previsão do Tempo"},
            {"external_id": "alerts", "name": "Weather Alerts", "description": "Alertas Meteorológicos"},
        ]

    async def discover_resources(self, dataset_external_id: str) -> list[dict]:
        resources = []
        if dataset_external_id in ["historical_daily", "historical_hourly"]:
            async with build_client() as c:
                stations_data, _ = await get_json(c, f"{self.config.base_url}/estacoes")

            for station in stations_data:
                if isinstance(station, dict):
                    code = station.get("CD_ESTACAO")
                    if code:
                        resources.append({
                            "resource_id": f"{dataset_external_id}_{code}",
                            "name": f"{station.get('DC_NOME', code)} ({code})",
                            "format": "json",
                            "station_code": code,
                            "municipality_code": station.get("CD_MUNICIPIO", "").zfill(7),
                            "download_url": f"{self.config.base_url}/historico/{'diario' if 'daily' in dataset_external_id else 'horario'}/{code}/{{year}}/{{month}}",
                            "metadata": station
                        })
        return resources

    async def _get_stations_by_municipality(self, municipality_codes: list[str]) -> list[dict]:
        async with build_client() as c:
            stations_data, _ = await get_json(c, f"{self.config.base_url}/estacoes")

        result = []
        for station in stations_data:
            if isinstance(station, dict):
                muni_code = station.get("CD_MUNICIPIO", "").zfill(7)
                if muni_code in municipality_codes:
                    result.append(station)
        return result

    async def download_resource(self, resource: dict, target_path: str) -> dict:
        url = resource.get("download_url")
        if not url:
            return {"success": False, "error": "No download URL"}

        try:
            async with build_client() as c:
                content, _ = await get_content(c, url)

            with open(target_path, "wb") as f:
                f.write(content)

            return {"success": True, "file_path": target_path, "size_bytes": len(content)}
        except Exception as e:
            return {"success": False, "error": str(e)}

    async def parse_resource(self, file_path: str, resource: dict) -> list[dict]:
        fmt = resource.get("format", "json")

        if fmt == "json":
            import json
            with open(file_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, list):
                return data
            return [data]

        elif fmt in ["csv", "txt"]:
            import polars as pl
            df = pl.read_csv(file_path, encoding="utf-8", separator=",", infer_schema_length=10000)
            return df.to_dicts()

        elif fmt in ["xlsx", "xls"]:
            wb = openpyxl.load_workbook(file_path, read_only=True, data_only=True)
            ws = wb.active
            headers = [cell.value for cell in next(ws.iter_rows(max_row=1))]
            rows = []
            for row in ws.iter_rows(min_row=2, values_only=True):
                rows.append(dict(zip(headers, row)))
            wb.close()
            return rows

        elif fmt == "zip":
            results = []
            with zipfile.ZipFile(file_path, "r") as z:
                for name in z.namelist():
                    if name.endswith((".json", ".csv", ".txt", ".xlsx", ".xls")):
                        with z.open(name) as f:
                            content = f.read()
                            import tempfile
                            with tempfile.NamedTemporaryFile(suffix=name, delete=False) as tmp:
                                tmp.write(content)
                                tmp_path = tmp.name
                            try:
                                parsed = await self.parse_resource(tmp_path, {"format": name.split(".")[-1]})
                                results.extend(parsed)
                            finally:
                                import os
                                os.unlink(tmp_path)
            return results

        return []

    async def transform_data(self, data: list[dict], dataset: dict) -> list[dict]:
        transformed = []
        for row in data:
            muni_code = str(row.get("CD_MUNICIPIO", "")).zfill(7)
            station_code = str(row.get("CD_ESTACAO", row.get("station_code", "")))
            year = int(row.get("ANO", row.get("year", 0)))
            month = int(row.get("MES", row.get("month", 0)))
            day = int(row.get("DIA", row.get("day", 1)))

            value_fields = ["TEM_INS", "TEM_MAX", "TEM_MIN", "UMD_INS", "UMD_MAX", "UMD_MIN", "PRE_INS", "VEN_VEL", "VEN_DIR", "RAD_GLO", "CHUVA"]
            unit_map = {"TEM_INS": "Celsius", "TEM_MAX": "Celsius", "TEM_MIN": "Celsius", "UMD_INS": "percent", "UMD_MAX": "percent", "UMD_MIN": "percent", "PRE_INS": "hPa", "VEN_VEL": "m/s", "VEN_DIR": "degrees", "RAD_GLO": "W/m2", "CHUVA": "mm"}

            for field in value_fields:
                if field in row and row[field] is not None and row[field] != "":
                    try:
                        num_value = float(row[field])
                        transformed.append({
                            "municipality_code": muni_code,
                            "station_code": station_code,
                            "year": year,
                            "month": month,
                            "day": day,
                            "indicator_code": field,
                            "indicator_name": field,
                            "value": num_value,
                            "unit": unit_map.get(field, ""),
                            "source_dataset": dataset.get("external_id", ""),
                            "source_period": f"{year}-{month:02d}-{day:02d}",
                            "metadata": {"original_field": field, "original_value": row[field]}
                        })
                    except (ValueError, TypeError):
                        continue

        return transformed

    async def validate_data(self, data: list[dict], dataset: dict) -> tuple[bool, list[dict]]:
        errors = []
        for row in data:
            if len(row.get("municipality_code", "")) != 7 and row.get("municipality_code"):
                errors.append({"row": row, "error": "Invalid municipality code length"})
            if not (1960 <= row.get("year", 0) <= 2030):
                errors.append({"row": row, "error": "Invalid year"})
            if not (1 <= row.get("month", 0) <= 12):
                errors.append({"row": row, "error": "Invalid month"})
            if not (1 <= row.get("day", 0) <= 31):
                errors.append({"row": row, "error": "Invalid day"})

        return len(errors) == 0, errors

    async def publish_data(self, data: list[dict], dataset: dict) -> dict:
        return {"published": len(data), "target": "domain.weather_inmet"}


register(INMETConnector())