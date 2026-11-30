import httpx
import io
import zipfile
import openpyxl
from typing import Optional

from ribeira_data_hub.core.config import settings
from ribeira_data_hub.connectors.http_client import build_client, get_json, get_content
from ribeira_data_hub.connectors.registry.base import Connector, ConnectorConfig
from ribeira_data_hub.connectors.registry.registry import register


class SICONFIConnector(Connector):
    config = ConnectorConfig(
        connector_id="siconfi_public_finance",
        name="SICONFI Public Finance Data",
        source="Secretaria do Tesouro Nacional",
        kind="api",
        base_url="https://apidatalake.tesouro.gov.br/ords/siconfi/tt",
        auth_type="none",
        supported_datasets=[
            "rgf_municipal",
            "rgf_estados",
            "rreo_municipal",
            "rreo_estados",
            "rgf_resumido",
            "rreo_resumido",
            "demonstrativos_contabeis",
            "notas_explicativas"
        ],
        discovery_strategy={
            "method": "siconfi_api_list",
            "endpoint": "/entidades",
            "period_endpoint": "/periodos",
            "filter": {
                "esfera": "M",
                "tipo_demonstrativo": ["RGF", "RREO"]
            }
        },
        download_strategy={
            "method": "siconfi_direct_download",
            "endpoints": {
                "rgf": "/rgf",
                "rreo": "/rreo",
                "demonstrativos": "/demonstrativos",
                "notas": "/notas"
            }
        },
        parsing_strategy={
            "json": {"engine": "polars"},
            "csv": {"encoding": "utf-8", "sep": ";", "engine": "polars"},
            "xlsx": {"engine": "openpyxl"},
            "zip": {"extract": True, "parse_nested": True}
        },
        transformation_strategy={
            "municipality_code_field": "cod_ibge",
            "year_field": "exercicio",
            "period_field": "periodo",
            "account_code_field": "conta",
            "account_name_field": "descricao_conta",
            "value_fields": ["vl_conta", "vl_saldo_inicial", "vl_saldo_final", "vl_movimento_debito", "vl_movimento_credito"],
            "unit_mapping": {"vl_conta": "BRL", "vl_saldo_inicial": "BRL", "vl_saldo_final": "BRL", "vl_movimento_debito": "BRL", "vl_movimento_credito": "BRL"}
        },
        validation_strategy={
            "required_fields": ["cod_ibge", "exercicio", "periodo", "conta"],
            "municipality_code_length": 7,
            "year_range": [2000, 2030],
            "period_range": [1, 6]
        },
        publication_strategy={
            "target_schema": "domain",
            "target_table": "finance_siconfi",
            "upsert_keys": ["municipality_code", "year", "period", "indicator_code", "account_code"]
        },
        rate_limit_rpm=60,
        timeout_seconds=120,
        retry_policy={"max_retries": 3, "retry_delay_seconds": 60, "exponential_backoff": True},
        license="CC-BY 4.0",
        metadata={
            "description": "SICONFI - Sistema de Informações Contábeis e Fiscais do Setor Público Brasileiro",
            "documentation_url": "https://www.tesourotransparente.gov.br/ckan/dataset/siconfi"
        }
    )

    def __init__(self):
        self._client = None

    async def health(self) -> bool:
        try:
            async with httpx.AsyncClient(timeout=10) as c:
                r = await c.get(f"{self.config.base_url}/entidades")
                return r.status_code == 200
        except Exception:
            return False

    async def discover_metadata(self) -> dict:
        async with build_client() as c:
            data, _ = await get_json(c, f"{self.config.base_url}/entidades")
        return {"entities": data.get("items", []), "count": len(data.get("items", []))}

    async def collect(self, **kwargs) -> list[dict]:
        dataset_code = kwargs.get("dataset_code", "rgf_municipal")
        year = kwargs.get("year", "latest")
        period = kwargs.get("period", "latest")
        municipality_codes = kwargs.get("municipalities", [])

        resources = await self.discover_resources(dataset_code)
        results = []

        for resource in resources:
            if year != "latest" and str(year) != str(resource.get("exercicio", "")):
                continue
            if period != "latest" and str(period) != str(resource.get("periodo", "")):
                continue

            file_info = await self.download_resource(resource, f"/tmp/siconfi_{resource['resource_id']}")
            if file_info.get("success"):
                parsed = await self.parse_resource(file_info["file_path"], resource)
                transformed = await self.transform_data(parsed, {"external_id": dataset_code})
                validated, errors = await self.validate_data(transformed, {"external_id": dataset_code})
                if validated:
                    results.extend(transformed)

        return results

    async def discover_datasets(self) -> list[dict]:
        datasets = [
            {"external_id": "rgf_municipal", "name": "RGF Municipal", "description": "Relatório de Gestão Fiscal - Municípios", "period_type": "bimester"},
            {"external_id": "rgf_estados", "name": "RGF Estados", "description": "Relatório de Gestão Fiscal - Estados", "period_type": "bimester"},
            {"external_id": "rreo_municipal", "name": "RREO Municipal", "description": "Relatório Resumido da Execução Orçamentária - Municípios", "period_type": "bimester"},
            {"external_id": "rreo_estados", "name": "RREO Estados", "description": "Relatório Resumido da Execução Orçamentária - Estados", "period_type": "bimester"},
            {"external_id": "rgf_resumido", "name": "RGF Resumido", "description": "RGF Resumido", "period_type": "bimester"},
            {"external_id": "rreo_resumido", "name": "RREO Resumido", "description": "RREO Resumido", "period_type": "bimester"},
        ]
        return datasets

    async def discover_resources(self, dataset_external_id: str) -> list[dict]:
        async with build_client() as c:
            data, _ = await get_json(c, f"{self.config.base_url}/periodos")

        periods = data.get("items", [])
        resources = []

        for period in periods:
            exercicio = period.get("exercicio")
            periodo = period.get("periodo")
            resources.append({
                "resource_id": f"{dataset_external_id}_{exercicio}_{periodo}",
                "name": f"{dataset_external_id} {exercicio} P{periodo}",
                "format": "json",
                "exercicio": exercicio,
                "periodo": periodo,
                "download_url": f"{self.config.base_url}/{dataset_external_id}?exercicio={exercicio}&periodo={periodo}&esfera=M",
                "metadata": period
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
        fmt = resource.get("format", "json")

        if fmt == "json":
            import json
            with open(file_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict) and "items" in data:
                return data["items"]
            elif isinstance(data, list):
                return data
            return [data]

        elif fmt in ["csv", "txt"]:
            import polars as pl
            df = pl.read_csv(file_path, encoding="utf-8", separator=";", infer_schema_length=10000)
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
            muni_code = str(row.get("cod_ibge", row.get("codigo_ibge", ""))).zfill(7)
            year = int(row.get("exercicio", row.get("ano", 0)))
            period = int(row.get("periodo", row.get("bimestre", 0)))
            account_code = str(row.get("conta", row.get("codigo_conta", "")))
            account_name = str(row.get("descricao_conta", row.get("nome_conta", "")))

            value_fields = ["vl_conta", "vl_saldo_inicial", "vl_saldo_final", "vl_movimento_debito", "vl_movimento_credito"]
            for field in value_fields:
                if field in row and row[field] is not None and row[field] != "":
                    try:
                        num_value = float(row[field])
                        transformed.append({
                            "municipality_code": muni_code,
                            "year": year,
                            "period": period,
                            "indicator_code": field,
                            "indicator_name": field,
                            "value": num_value,
                            "unit": "BRL",
                            "account_code": account_code,
                            "account_name": account_name,
                            "source_dataset": dataset.get("external_id", ""),
                            "source_period": f"{year}P{period}",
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
            if not (2000 <= row.get("year", 0) <= 2030):
                errors.append({"row": row, "error": "Invalid year"})
            if not (1 <= row.get("period", 0) <= 6):
                errors.append({"row": row, "error": "Invalid period (1-6)"})

        return len(errors) == 0, errors

    async def publish_data(self, data: list[dict], dataset: dict) -> dict:
        return {"published": len(data), "target": "domain.finance_siconfi"}


register(SICONFIConnector())