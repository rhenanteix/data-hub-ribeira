import httpx
import io
import zipfile
import openpyxl
from typing import Optional

from ribeira_data_hub.core.config import settings
from ribeira_data_hub.connectors.http_client import build_client, get_json, get_content
from ribeira_data_hub.connectors.registry.base import Connector, ConnectorConfig
from ribeira_data_hub.connectors.registry.registry import register


class RAISConnector(Connector):
    config = ConnectorConfig(
        connector_id="rais_labor_market",
        name="RAIS Labor Market Data",
        source="Ministério do Trabalho e Emprego",
        kind="api",
        base_url="https://dadosabertos.rais.gov.br/api/3/action",
        auth_type="none",
        supported_datasets=[
            "rais_vinculos",
            "rais_estabelecimentos",
            "rais_municipios",
            "rais_setores",
            "rais_ocupacoes"
        ],
        discovery_strategy={
            "method": "ckan_package_list",
            "endpoint": "/package_list",
            "filter": {
                "groups": ["rais", "vinculos", "estabelecimentos", "mercado-trabalho"]
            }
        },
        download_strategy={
            "method": "ckan_resource_download",
            "resource_filter": {
                "format": ["csv", "txt", "zip", "7z"]
            }
        },
        parsing_strategy={
            "csv": {"encoding": "latin1", "sep": ";", "engine": "polars"},
            "txt": {"encoding": "latin1", "sep": ";", "engine": "polars"},
            "zip": {"extract": True, "parse_nested": True},
            "7z": {"extract": True, "parse_nested": True, "tool": "py7zr"}
        },
        transformation_strategy={
            "municipality_code_field": "MUNICIPIO",
            "year_field": "ANO",
            "category_field": "CATEGORIA",
            "subcategory_field": "SUBCATEGORIA",
            "value_fields": ["QTD_VINCULOS", "QTD_ESTABELECIMENTOS", "MEDIA_SALARIOS", "MEDIA_HORAS"],
            "unit_mapping": {"QTD_VINCULOS": "count", "QTD_ESTABELECIMENTOS": "count", "MEDIA_SALARIOS": "BRL", "MEDIA_HORAS": "hours"}
        },
        validation_strategy={
            "required_fields": ["MUNICIPIO", "ANO"],
            "municipality_code_length": 7,
            "year_range": [1985, 2030]
        },
        publication_strategy={
            "target_schema": "domain",
            "target_table": "labor_rais",
            "upsert_keys": ["municipality_code", "year", "indicator_code", "category", "subcategory"]
        },
        rate_limit_rpm=30,
        timeout_seconds=300,
        retry_policy={"max_retries": 3, "retry_delay_seconds": 180, "exponential_backoff": True},
        license="CC-BY 4.0",
        metadata={
            "description": "RAIS - Relação Anual de Informações Sociais",
            "documentation_url": "https://www.gov.br/trabalho/pt-br/assuntos/estatisticas-trabalho/rais"
        }
    )

    def __init__(self):
        self._client = None

    async def health(self) -> bool:
        try:
            async with httpx.AsyncClient(timeout=10) as c:
                r = await c.get(f"{self.config.base_url}/package_list")
                return r.status_code == 200
        except Exception:
            return False

    async def discover_metadata(self) -> dict:
        async with build_client() as c:
            data, _ = await get_json(c, f"{self.config.base_url}/package_list")
        return {"packages": data.get("result", []), "count": len(data.get("result", []))}

    async def collect(self, **kwargs) -> list[dict]:
        dataset_code = kwargs.get("dataset_code", "rais_vinculos")
        year = kwargs.get("year", "latest")
        municipality_codes = kwargs.get("municipalities", [])

        resources = await self.discover_resources(dataset_code)
        results = []

        for resource in resources:
            resource_name = resource.get("name", "").lower()
            if year != "latest" and str(year) not in resource_name:
                continue

            file_info = await self.download_resource(resource, f"/tmp/rais_{resource['resource_id']}")
            if file_info.get("success"):
                parsed = await self.parse_resource(file_info["file_path"], resource)
                transformed = await self.transform_data(parsed, {"external_id": dataset_code})
                validated, errors = await self.validate_data(transformed, {"external_id": dataset_code})
                if validated:
                    results.extend(transformed)

        return results

    async def discover_datasets(self) -> list[dict]:
        async with build_client() as c:
            data, _ = await get_json(c, f"{self.config.base_url}/package_list")

        datasets = []
        for pkg_name in data.get("result", []):
            if any(g in pkg_name.lower() for g in ["rais", "vinculo", "estabelecimento", "mercado-trabalho", "ocupacao", "setor"]):
                pkg_data, _ = await get_json(c, f"{self.config.base_url}/package_show?id={pkg_name}")
                pkg = pkg_data.get("result", {})
                datasets.append({
                    "external_id": pkg_name,
                    "name": pkg.get("title", pkg_name),
                    "description": pkg.get("notes", ""),
                    "resources": pkg.get("resources", []),
                    "metadata": pkg
                })

        return datasets

    async def discover_resources(self, dataset_external_id: str) -> list[dict]:
        async with build_client() as c:
            data, _ = await get_json(c, f"{self.config.base_url}/package_show?id={dataset_external_id}")

        pkg = data.get("result", {})
        resources = []

        for res in pkg.get("resources", []):
            fmt = res.get("format", "").lower()
            if fmt in ["csv", "txt", "zip", "7z"]:
                resources.append({
                    "resource_id": res.get("id"),
                    "name": res.get("name"),
                    "format": fmt,
                    "size_bytes": res.get("size"),
                    "download_url": res.get("url"),
                    "description": res.get("description", ""),
                    "metadata": res
                })

        return resources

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
        fmt = resource.get("format", "").lower()

        if fmt in ["csv", "txt"]:
            import polars as pl
            df = pl.read_csv(file_path, encoding="latin1", separator=";", infer_schema_length=10000)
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
                    if name.endswith((".csv", ".txt", ".xlsx", ".xls")):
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

        elif fmt == "7z":
            try:
                import py7zr
                results = []
                with py7zr.SevenZipFile(file_path, "r") as z:
                    z.extractall(path="/tmp/rais_7z_extract")
                    import os
                    for root, dirs, files in os.walk("/tmp/rais_7z_extract"):
                        for file in files:
                            if file.endswith((".csv", ".txt", ".xlsx", ".xls")):
                                full_path = os.path.join(root, file)
                                parsed = await self.parse_resource(full_path, {"format": file.split(".")[-1]})
                                results.extend(parsed)
                return results
            except Exception as e:
                return [{"error": f"7z extraction failed: {e}"}]

        return []

    async def transform_data(self, data: list[dict], dataset: dict) -> list[dict]:
        transformed = []
        for row in data:
            muni_code = str(row.get("MUNICIPIO", row.get("CO_MUNICIPIO", ""))).zfill(7)
            year = int(row.get("ANO", row.get("ANO_BASE", 0)))
            category = str(row.get("CATEGORIA", row.get("CATEGORIA_RAIS", "")))
            subcategory = str(row.get("SUBCATEGORIA", row.get("SUBCATEGORIA_RAIS", "")))

            value_fields = ["QTD_VINCULOS", "QTD_ESTABELECIMENTOS", "MEDIA_SALARIOS", "MEDIA_HORAS", "QTD_HORAS_CONTRATUAIS"]
            for field in value_fields:
                if field in row and row[field] is not None and row[field] != "":
                    try:
                        num_value = float(row[field])
                        unit_map = {"QTD_VINCULOS": "count", "QTD_ESTABELECIMENTOS": "count", "MEDIA_SALARIOS": "BRL", "MEDIA_HORAS": "hours", "QTD_HORAS_CONTRATUAIS": "hours"}
                        transformed.append({
                            "municipality_code": muni_code,
                            "year": year,
                            "indicator_code": field,
                            "indicator_name": field,
                            "value": num_value,
                            "unit": unit_map.get(field, "count"),
                            "category": category,
                            "subcategory": subcategory,
                            "source_dataset": dataset.get("external_id", ""),
                            "source_period": str(year),
                            "metadata": {"original_field": field, "original_value": row[field]}
                        })
                    except (ValueError, TypeError):
                        continue

        return transformed

    async def validate_data(self, data: list[dict], dataset: dict) -> tuple[bool, list[dict]]:
        errors = []
        for row in data:
            if len(row.get("municipality_code", "")) != 7:
                errors.append({"row": row, "error": "Invalid municipality code length"})
            if not (1985 <= row.get("year", 0) <= 2030):
                errors.append({"row": row, "error": "Invalid year"})

        return len(errors) == 0, errors

    async def publish_data(self, data: list[dict], dataset: dict) -> dict:
        return {"published": len(data), "target": "domain.labor_rais"}


register(RAISConnector())