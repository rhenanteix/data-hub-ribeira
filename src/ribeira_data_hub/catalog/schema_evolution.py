import json
import hashlib
from datetime import datetime
from typing import Optional
from dataclasses import dataclass

import polars as pl
from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert

from ..core.database import SessionLocal


@dataclass
class SchemaChange:
    column_name: str
    change_type: str
    old_type: Optional[str] = None
    new_type: Optional[str] = None
    old_unit: Optional[str] = None
    new_unit: Optional[str] = None
    description: str = ""


@dataclass
class EvolutionResult:
    dataset_id: int
    from_version: str
    to_version: str
    changes: list[SchemaChange]
    is_compatible: bool
    migration_sql: Optional[str]
    applied_at: datetime


class SchemaEvolutionEngine:
    def __init__(self):
        self.type_compatibility = {
            ("Int8", "Int16"): True,
            ("Int16", "Int32"): True,
            ("Int32", "Int64"): True,
            ("Float32", "Float64"): True,
            ("Utf8", "Utf8"): True,
            ("Boolean", "Boolean"): True,
            ("Date", "Date"): True,
            ("Datetime", "Datetime"): True,
        }

    async def detect_changes(
        self,
        dataset_id: int,
        new_schema: dict,
        new_version: str
    ) -> EvolutionResult:
        async with SessionLocal() as session:
            result = await session.execute(
                text("SELECT schema_definition, schema_version FROM catalog.datasets WHERE id = :id"),
                {"id": dataset_id}
            )
            row = result.first()

            if not row:
                return EvolutionResult(
                    dataset_id=dataset_id,
                    from_version="0.0",
                    to_version=new_version,
                    changes=[SchemaChange(c, "added", new_type=t) for c, t in new_schema.items()],
                    is_compatible=True,
                    migration_sql=None,
                    applied_at=datetime.utcnow()
                )

            old_schema = row.schema_definition or {}
            old_version = row.schema_version or "1.0"

            changes = self._compare_schemas(old_schema, new_schema)
            is_compatible = self._check_compatibility(changes)
            migration_sql = self._generate_migration_sql(dataset_id, changes) if not is_compatible else None

            return EvolutionResult(
                dataset_id=dataset_id,
                from_version=old_version,
                to_version=new_version,
                changes=changes,
                is_compatible=is_compatible,
                migration_sql=migration_sql,
                applied_at=datetime.utcnow()
            )

    def _compare_schemas(self, old_schema: dict, new_schema: dict) -> list[SchemaChange]:
        changes = []
        old_cols = set(old_schema.keys())
        new_cols = set(new_schema.keys())

        for col in old_cols - new_cols:
            changes.append(SchemaChange(col, "removed", old_type=old_schema[col]))

        for col in new_cols - old_cols:
            changes.append(SchemaChange(col, "added", new_type=new_schema[col]))

        for col in old_cols & new_cols:
            old_type = old_schema[col]
            new_type = new_schema[col]
            if old_type != new_type:
                compat = self._types_compatible(old_type, new_type)
                changes.append(SchemaChange(
                    col, "type_changed", old_type=old_type, new_type=new_type,
                    description=f"Type changed from {old_type} to {new_type} ({'compatible' if compat else 'incompatible'})"
                ))

        return changes

    def _types_compatible(self, old_type: str, new_type: str) -> bool:
        if old_type == new_type:
            return True
        return self.type_compatibility.get((old_type, new_type), False)

    def _check_compatibility(self, changes: list[SchemaChange]) -> bool:
        for change in changes:
            if change.change_type == "removed":
                return False
            if change.change_type == "type_changed" and not self._types_compatible(change.old_type, change.new_type):
                return False
        return True

    def _generate_migration_sql(self, dataset_id: int, changes: list[SchemaChange]) -> str:
        statements = []
        for change in changes:
            if change.change_type == "added":
                statements.append(f"ALTER TABLE catalog.datasets ADD COLUMN {change.column_name} {change.new_type};")
            elif change.change_type == "type_changed":
                statements.append(f"ALTER TABLE catalog.datasets ALTER COLUMN {change.column_name} TYPE {change.new_type} USING {change.column_name}::{change.new_type};")
            elif change.change_type == "removed":
                statements.append(f"ALTER TABLE catalog.datasets DROP COLUMN {change.column_name};")
        return "\n".join(statements)

    async def apply_evolution(self, result: EvolutionResult, auto_apply: bool = False) -> bool:
        if result.is_compatible or auto_apply:
            async with SessionLocal() as session:
                added = [c.column_name for c in result.changes if c.change_type == "added"]
                removed = [c.column_name for c in result.changes if c.change_type == "removed"]
                renamed = {c.column_name: c.new_type for c in result.changes if c.change_type == "type_changed"}
                type_changes = [{"column": c.column_name, "old_type": c.old_type, "new_type": c.new_type} for c in result.changes if c.change_type == "type_changed"]
                unit_changes = [{"column": c.column_name, "old_unit": c.old_unit, "new_unit": c.new_unit} for c in result.changes if c.old_unit or c.new_unit]

                stmt = pg_insert(text("catalog.schema_evolution")).values(
                    dataset_id=result.dataset_id,
                    from_version=result.from_version,
                    to_version=result.to_version,
                    changes=[{"column": c.column_name, "type": c.change_type, "old_type": c.old_type, "new_type": c.new_type, "description": c.description} for c in result.changes],
                    added_columns=added,
                    removed_columns=removed,
                    renamed_columns=renamed,
                    type_changes=type_changes,
                    unit_changes=unit_changes,
                    is_compatible=result.is_compatible,
                    migration_sql=result.migration_sql,
                    applied_at=result.applied_at,
                    metadata={}
                )
                await session.execute(stmt)

                await session.execute(
                    text("UPDATE catalog.datasets SET schema_definition = :schema, schema_version = :version, updated_at = now() WHERE id = :id"),
                    {"schema": {c.column_name: c.new_type for c in result.changes if c.change_type in ["added", "type_changed"]}, "version": result.to_version, "id": result.dataset_id}
                )
                await session.commit()
            return True
        return False

    async def quarantine_incompatible(self, dataset_id: int, resource_id: int, data: bytes, reason: str, details: dict) -> int:
        checksum = hashlib.sha256(data).hexdigest()
        async with SessionLocal() as session:
            stmt = pg_insert(text("catalog.quarantine")).values(
                dataset_id=dataset_id,
                resource_id=resource_id,
                reason=reason,
                details=details,
                original_data=data,
                original_checksum=checksum,
                detected_at=datetime.utcnow(),
                metadata={}
            ).returning(text("id"))
            result = await session.execute(stmt)
            row = result.first()
            await session.commit()
            return row[0] if row else 0


schema_evolution_engine = SchemaEvolutionEngine()