import re
import asyncio
import json
from typing import Optional
from dataclasses import dataclass
from difflib import get_close_matches

from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert

from ..core.database import SessionLocal
from ..core.config import settings


@dataclass
class TerritoryResolution:
    input_type: str
    input_value: str
    resolved_code: Optional[str]
    resolved_name: Optional[str]
    resolved_uf: Optional[str]
    resolution_type: str
    confidence: float
    alternatives: list[dict]


class UniversalTerritoryResolver:
    def __init__(self):
        self._cache = {}
        self._municipality_index = {}
        self._name_index = {}
        self._uf_index = {}
        self._institutional_codes = {}
        self._initialized = False

    async def initialize(self):
        if self._initialized:
            return

        async with SessionLocal() as session:
            result = await session.execute(text("""
                SELECT code_ibge7, code_ibge6, name, uf,
                       code_siafi, code_siconfi, code_rais, code_caged, code_inep, code_turismo
                FROM territory.municipality_codes
                WHERE is_active = true
            """))
            for row in result:
                code7 = row.code_ibge7
                code6 = row.code_ibge6
                name = row.name.upper()
                uf = row.uf

                self._municipality_index[code7] = row
                self._municipality_index[code6] = row
                self._name_index.setdefault(name, []).append(row)
                self._uf_index.setdefault(uf, []).append(row)

                for inst_code, inst_type in [
                    (row.code_siafi, "siafi"),
                    (row.code_siconfi, "siconfi"),
                    (row.code_rais, "rais"),
                    (row.code_caged, "caged"),
                    (row.code_inep, "inep"),
                    (row.code_turismo, "turismo")
                ]:
                    if inst_code:
                        self._institutional_codes.setdefault(inst_type, {})[inst_code] = row

        self._initialized = True

    async def resolve(self, input_value: str, input_type: str = "auto") -> TerritoryResolution:
        await self.initialize()

        cache_key = f"{input_type}:{input_value}"
        if cache_key in self._cache:
            return self._cache[cache_key]

        if input_type == "auto":
            input_type = self._detect_input_type(input_value)

        resolution = None

        if input_type == "ibge7":
            resolution = await self._resolve_ibge7(input_value)
        elif input_type == "ibge6":
            resolution = await self._resolve_ibge6(input_value)
        elif input_type == "name":
            resolution = await self._resolve_name(input_value)
        elif input_type == "uf":
            resolution = await self._resolve_uf(input_value)
        elif input_type == "coordinate":
            resolution = await self._resolve_coordinate(input_value)
        elif input_type in ["siafi", "siconfi", "rais", "caged", "inep", "turismo"]:
            resolution = await self._resolve_institutional(input_value, input_type)

        if not resolution:
            resolution = TerritoryResolution(
                input_type=input_type,
                input_value=input_value,
                resolved_code=None,
                resolved_name=None,
                resolved_uf=None,
                resolution_type="failed",
                confidence=0.0,
                alternatives=[]
            )

        await self._cache_result(cache_key, resolution)
        return resolution

    def _detect_input_type(self, value: str) -> str:
        value = value.strip().upper()

        if re.match(r"^\d{7}$", value):
            return "ibge7"
        if re.match(r"^\d{6}$", value):
            return "ibge6"
        if re.match(r"^[A-Z]{2}$", value):
            return "uf"
        if re.match(r"^-?\d+\.?\d*,-?\d+\.?\d*$", value.replace(" ", "")):
            return "coordinate"
        if re.match(r"^\d{4,6}$", value):
            return "institutional"

        return "name"

    async def _resolve_ibge7(self, code: str) -> Optional[TerritoryResolution]:
        code = code.zfill(7)
        row = self._municipality_index.get(code)
        if row:
            return TerritoryResolution(
                input_type="ibge7",
                input_value=code,
                resolved_code=row.code_ibge7,
                resolved_name=row.name,
                resolved_uf=row.uf,
                resolution_type="exact",
                confidence=1.0,
                alternatives=[]
            )
        return None

    async def _resolve_ibge6(self, code: str) -> Optional[TerritoryResolution]:
        code = code.zfill(6)
        row = self._municipality_index.get(code)
        if row:
            return TerritoryResolution(
                input_type="ibge6",
                input_value=code,
                resolved_code=row.code_ibge7,
                resolved_name=row.name,
                resolved_uf=row.uf,
                resolution_type="exact",
                confidence=1.0,
                alternatives=[]
            )
        return None

    async def _resolve_name(self, name: str) -> Optional[TerritoryResolution]:
        name_upper = name.upper().strip()
        exact_matches = self._name_index.get(name_upper, [])

        if len(exact_matches) == 1:
            row = exact_matches[0]
            return TerritoryResolution(
                input_type="name",
                input_value=name,
                resolved_code=row.code_ibge7,
                resolved_name=row.name,
                resolved_uf=row.uf,
                resolution_type="exact",
                confidence=1.0,
                alternatives=[{"code": r.code_ibge7, "name": r.name, "uf": r.uf} for r in exact_matches[1:]]
            )

        if exact_matches:
            return TerritoryResolution(
                input_type="name",
                input_value=name,
                resolved_code=exact_matches[0].code_ibge7,
                resolved_name=exact_matches[0].name,
                resolved_uf=exact_matches[0].uf,
                resolution_type="exact",
                confidence=0.9,
                alternatives=[{"code": r.code_ibge7, "name": r.name, "uf": r.uf} for r in exact_matches[1:]]
            )

        all_names = list(self._name_index.keys())
        fuzzy_matches = get_close_matches(name_upper, all_names, n=5, cutoff=0.7)

        if fuzzy_matches:
            best_match = fuzzy_matches[0]
            rows = self._name_index[best_match]
            alternatives = []
            for fm in fuzzy_matches[1:]:
                for r in self._name_index[fm]:
                    alternatives.append({"code": r.code_ibge7, "name": r.name, "uf": r.uf})

            return TerritoryResolution(
                input_type="name",
                input_value=name,
                resolved_code=rows[0].code_ibge7,
                resolved_name=rows[0].name,
                resolved_uf=rows[0].uf,
                resolution_type="fuzzy",
                confidence=0.7,
                alternatives=alternatives
            )

        return None

    async def _resolve_uf(self, uf: str) -> Optional[TerritoryResolution]:
        uf = uf.upper()
        rows = self._uf_index.get(uf, [])
        if rows:
            return TerritoryResolution(
                input_type="uf",
                input_value=uf,
                resolved_code=None,
                resolved_name=uf,
                resolved_uf=uf,
                resolution_type="exact",
                confidence=1.0,
                alternatives=[{"code": r.code_ibge7, "name": r.name, "uf": r.uf} for r in rows[:10]]
            )
        return None

    async def _resolve_coordinate(self, coord: str) -> Optional[TerritoryResolution]:
        try:
            parts = coord.replace(" ", "").split(",")
            lat = float(parts[0])
            lon = float(parts[1])

            async with SessionLocal() as session:
                result = await session.execute(text("""
                    SELECT code_ibge7, name, uf,
                           ST_Distance(geometry::geography, ST_SetSRID(ST_MakePoint(:lon, :lat), 4326)::geography) as dist
                    FROM territory.municipality_codes
                    WHERE is_active = true AND geometry IS NOT NULL
                    ORDER BY dist LIMIT 1
                """), {"lat": lat, "lon": lon})
                row = result.first()
                if row:
                    return TerritoryResolution(
                        input_type="coordinate",
                        input_value=coord,
                        resolved_code=row.code_ibge7,
                        resolved_name=row.name,
                        resolved_uf=row.uf,
                        resolution_type="coordinate",
                        confidence=max(0.5, 1.0 - (row.dist / 100000)),
                        alternatives=[]
                    )
        except Exception:
            pass
        return None

    async def _resolve_institutional(self, code: str, inst_type: str) -> Optional[TerritoryResolution]:
        mapping = self._institutional_codes.get(inst_type, {})
        row = mapping.get(code)
        if row:
            return TerritoryResolution(
                input_type=inst_type,
                input_value=code,
                resolved_code=row.code_ibge7,
                resolved_name=row.name,
                resolved_uf=row.uf,
                resolution_type="institutional",
                confidence=1.0,
                alternatives=[]
            )
        return None

    async def _cache_result(self, cache_key: str, resolution: TerritoryResolution):
        self._cache[cache_key] = resolution

        async with SessionLocal() as session:
            await session.execute(text("""
                INSERT INTO territory.resolver_cache (input_type, input_value, resolved_code, resolved_name, resolved_uf, resolution_type, confidence, alternatives)
                VALUES (:input_type, :input_value, :resolved_code, :resolved_name, :resolved_uf, :resolution_type, :confidence, :alternatives)
                ON CONFLICT (input_type, input_value) DO UPDATE SET
                    resolved_code = EXCLUDED.resolved_code,
                    resolved_name = EXCLUDED.resolved_name,
                    resolved_uf = EXCLUDED.resolved_uf,
                    resolution_type = EXCLUDED.resolution_type,
                    confidence = EXCLUDED.confidence,
                    alternatives = EXCLUDED.alternatives
            """), {
                "input_type": resolution.input_type,
                "input_value": resolution.input_value,
                "resolved_code": resolution.resolved_code,
                "resolved_name": resolution.resolved_name,
                "resolved_uf": resolution.resolved_uf,
                "resolution_type": resolution.resolution_type,
                "confidence": resolution.confidence,
                "alternatives": json.dumps(resolution.alternatives)
            })
            await session.commit()

    async def bulk_resolve(self, inputs: list[tuple[str, str]]) -> list[TerritoryResolution]:
        return await asyncio.gather(*[self.resolve(v, t) for v, t in inputs])

    async def populate_from_ibge(self):
        import httpx
        
        fallback_urls = [
            "https://raw.githubusercontent.com/tbrugz/geodata-br/master/geojson/geojs-100-mun.json",
            "https://raw.githubusercontent.com/tbrugz/geodata-br/master/geojson/geojs-35-mun.json",
        ]

        data = None
        for fb_url in fallback_urls:
            try:
                async with httpx.AsyncClient(timeout=30) as c:
                    r = await c.get(fb_url)
                    if r.status_code == 200:
                        data = r.json()
                        break
            except Exception:
                continue
        
        if not data:
            raise Exception("Failed to fetch municipality data from all fallback sources")
        
        features = data.get("features", [])
        
        async with SessionLocal() as session:
            for feature in features:
                props = feature.get("properties", {})
                # Try different field names for different data sources
                code7 = str(props.get("CD_MUN", props.get("id", ""))).zfill(7)
                if not code7 or code7 == "0000000":
                    continue
                code6 = code7[:6]
                name = props.get("NM_MUN", props.get("name", ""))
                uf = props.get("SIGLA_UF", "SP")

                await session.execute(text("""
                    INSERT INTO territory.municipality_codes (code_ibge7, code_ibge6, name, uf, metadata)
                    VALUES (:code7, :code6, :name, :uf, :metadata)
                    ON CONFLICT (code_ibge7) DO UPDATE SET
                        name = EXCLUDED.name,
                        uf = EXCLUDED.uf,
                        metadata = EXCLUDED.metadata,
                        updated_at = now()
                """), {
                    "code7": code7,
                    "code6": code6,
                    "name": name,
                    "uf": uf,
                    "metadata": json.dumps({"source": "geodata-br", "properties": props})
                })

            await session.commit()

        self._initialized = False
        await self.initialize()


territory_resolver = UniversalTerritoryResolver()