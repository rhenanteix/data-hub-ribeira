import json
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..core.database import SessionLocal


@dataclass
class LineageEdge:
    source_type: str
    source_id: str
    target_type: str
    target_id: str
    relationship_type: str
    transformation_description: str | None
    pipeline_code: str | None
    pipeline_run_id: int | None
    metadata: dict[str, Any]


async def record_lineage(
    source_type: str,
    source_id: str,
    target_type: str,
    target_id: str,
    relationship_type: str,
    transformation_description: str | None = None,
    pipeline_code: str | None = None,
    pipeline_run_id: int | None = None,
    metadata: dict[str, Any] | None = None,
) -> int:
    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                INSERT INTO governance.data_lineage
                (source_type, source_id, target_type, target_id, relationship_type,
                 transformation_description, pipeline_code, pipeline_run_id, metadata)
                VALUES (:source_type, :source_id, :target_type, :target_id, :relationship_type,
                        :transformation, :pipeline_code, :pipeline_run_id, :metadata)
                ON CONFLICT (source_type, source_id, target_type, target_id, relationship_type) DO UPDATE SET
                    transformation_description = EXCLUDED.transformation_description,
                    pipeline_code = EXCLUDED.pipeline_code,
                    pipeline_run_id = EXCLUDED.pipeline_run_id,
                    metadata = EXCLUDED.metadata
                RETURNING id
            """),
            {
                "source_type": source_type,
                "source_id": source_id,
                "target_type": target_type,
                "target_id": target_id,
                "relationship_type": relationship_type,
                "transformation": transformation_description,
                "pipeline_code": pipeline_code,
                "pipeline_run_id": pipeline_run_id,
                "metadata": json.dumps(metadata or {}),
            },
        )
        await session.commit()
        return result.scalar()


async def record_bronze_to_silver_lineage(
    bronze_snapshot_id: int,
    pipeline_code: str,
    pipeline_run_id: int,
    dataset_code: str,
    silver_table: str,
    territory_codes: list[str],
) -> None:
    await record_lineage(
        source_type="bronze_snapshot",
        source_id=str(bronze_snapshot_id),
        target_type="silver_table",
        target_id=f"{silver_table}:{dataset_code}",
        relationship_type="transforms_to",
        transformation_description=f"Silver transformation for {dataset_code}",
        pipeline_code=pipeline_code,
        pipeline_run_id=pipeline_run_id,
        metadata={"territories": territory_codes, "dataset": dataset_code},
    )


async def record_silver_to_gold_lineage(
    pipeline_code: str,
    pipeline_run_id: int,
    indicator_codes: list[str],
    territory_codes: list[str],
) -> None:
    for indicator in indicator_codes:
        await record_lineage(
            source_type="silver_table",
            source_id=f"observations:{indicator}",
            target_type="gold_indicator",
            target_id=f"derived_indicators:{indicator}",
            relationship_type="derives",
            transformation_description=f"Gold consolidation for {indicator}",
            pipeline_code=pipeline_code,
            pipeline_run_id=pipeline_run_id,
            metadata={"territories": territory_codes},
        )


async def record_geo_lineage(
    pipeline_code: str,
    pipeline_run_id: int,
    source_dataset: str,
    target_table: str,
    territory_codes: list[str],
) -> None:
    await record_lineage(
        source_type="bronze_snapshot",
        source_id=source_dataset,
        target_type="silver_geometry",
        target_id=target_table,
        relationship_type="transforms_to",
        transformation_description=f"Geospatial transformation for {source_dataset}",
        pipeline_code=pipeline_code,
        pipeline_run_id=pipeline_run_id,
        metadata={"territories": territory_codes, "dataset": source_dataset},
    )


async def get_upstream_lineage(
    target_type: str,
    target_id: str,
    max_depth: int = 5,
) -> list[LineageEdge]:
    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                WITH RECURSIVE lineage_tree AS (
                    SELECT
                        source_type, source_id, target_type, target_id,
                        relationship_type, transformation_description,
                        pipeline_code, pipeline_run_id, metadata, 1 as depth
                    FROM governance.data_lineage
                    WHERE target_type = :target_type AND target_id = :target_id

                    UNION ALL

                    SELECT
                        dl.source_type, dl.source_id, dl.target_type, dl.target_id,
                        dl.relationship_type, dl.transformation_description,
                        dl.pipeline_code, dl.pipeline_run_id, dl.metadata, lt.depth + 1
                    FROM governance.data_lineage dl
                    JOIN lineage_tree lt ON lt.source_type = dl.target_type AND lt.source_id = dl.target_id
                    WHERE lt.depth < :max_depth
                )
                SELECT * FROM lineage_tree ORDER BY depth
            """),
            {"target_type": target_type, "target_id": target_id, "max_depth": max_depth},
        )
        return [
            LineageEdge(
                source_type=row.source_type,
                source_id=row.source_id,
                target_type=row.target_type,
                target_id=row.target_id,
                relationship_type=row.relationship_type,
                transformation_description=row.transformation_description,
                pipeline_code=row.pipeline_code,
                pipeline_run_id=row.pipeline_run_id,
                metadata=row.metadata,
            )
            for row in result
        ]


async def get_downstream_lineage(
    source_type: str,
    source_id: str,
    max_depth: int = 5,
) -> list[LineageEdge]:
    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                WITH RECURSIVE lineage_tree AS (
                    SELECT
                        source_type, source_id, target_type, target_id,
                        relationship_type, transformation_description,
                        pipeline_code, pipeline_run_id, metadata, 1 as depth
                    FROM governance.data_lineage
                    WHERE source_type = :source_type AND source_id = :source_id

                    UNION ALL

                    SELECT
                        dl.source_type, dl.source_id, dl.target_type, dl.target_id,
                        dl.relationship_type, dl.transformation_description,
                        dl.pipeline_code, dl.pipeline_run_id, dl.metadata, lt.depth + 1
                    FROM governance.data_lineage dl
                    JOIN lineage_tree lt ON lt.target_type = dl.source_type AND lt.target_id = dl.source_id
                    WHERE lt.depth < :max_depth
                )
                SELECT * FROM lineage_tree ORDER BY depth
            """),
            {"source_type": source_type, "source_id": source_id, "max_depth": max_depth},
        )
        return [
            LineageEdge(
                source_type=row.source_type,
                source_id=row.source_id,
                target_type=row.target_type,
                target_id=row.target_id,
                relationship_type=row.relationship_type,
                transformation_description=row.transformation_description,
                pipeline_code=row.pipeline_code,
                pipeline_run_id=row.pipeline_run_id,
                metadata=row.metadata,
            )
            for row in result
        ]


async def get_full_lineage_graph(
    node_type: str,
    node_id: str,
    max_depth: int = 5,
) -> dict[str, Any]:
    upstream = await get_upstream_lineage(node_type, node_id, max_depth)
    downstream = await get_downstream_lineage(node_type, node_id, max_depth)

    nodes = set()
    edges = []

    for edge in upstream:
        nodes.add((edge.source_type, edge.source_id))
        nodes.add((edge.target_type, edge.target_id))
        edges.append({
            "source": f"{edge.source_type}:{edge.source_id}",
            "target": f"{edge.target_type}:{edge.target_id}",
            "relationship": edge.relationship_type,
            "pipeline": edge.pipeline_code,
            "transformation": edge.transformation_description,
        })

    for edge in downstream:
        nodes.add((edge.source_type, edge.source_id))
        nodes.add((edge.target_type, edge.target_id))
        edges.append({
            "source": f"{edge.source_type}:{edge.source_id}",
            "target": f"{edge.target_type}:{edge.target_id}",
            "relationship": edge.relationship_type,
            "pipeline": edge.pipeline_code,
            "transformation": edge.transformation_description,
        })

    return {
        "center": f"{node_type}:{node_id}",
        "nodes": [{"type": t, "id": i, "label": f"{t}:{i}"} for t, i in nodes],
        "edges": edges,
    }