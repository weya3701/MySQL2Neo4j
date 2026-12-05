"""Writes nodes and relationships to Neo4j (or only logs them, in a dry run)."""

from __future__ import annotations

import logging
from collections.abc import Iterable
from typing import Any, Protocol

from neo4j import Driver, ManagedTransaction

from neo4jmodels import cypher
from neo4jmodels.config import NodeSpec, RelationSpec

logger = logging.getLogger(__name__)

Row = dict[str, Any]
SchemaTarget = tuple[str, tuple[str, ...]]


class Sink(Protocol):
    def ensure_schema(self, targets: Iterable[SchemaTarget], mode: str) -> None: ...

    def write_nodes(self, spec: NodeSpec, rows: list[Row]) -> int: ...

    def write_relationships(self, spec: RelationSpec, rows: list[Row]) -> int: ...

    def close(self) -> None: ...


def node_payload(spec: NodeSpec, rows: list[Row]) -> tuple[str, list[Row]]:
    if spec.map_create_mode == "create":
        query = cypher.create_nodes_query([spec.label, *spec.extra_labels])
        return query, [{"props": r} for r in rows]
    query = cypher.merge_nodes_query(spec.label, spec.key_properties, spec.extra_labels)
    return query, [{"key": [r[k] for k in spec.key_properties], "props": r} for r in rows]


def relationship_payload(spec: RelationSpec, rows: list[Row]) -> tuple[str, list[Row]]:
    query = cypher.relationships_query(
        spec.relation_name,
        spec.start_node_key[0],
        spec.start_node_key[1:],
        spec.end_node_key[0],
        spec.end_node_key[1:],
        spec.map_create_mode,
    )
    payload = [
        {
            "i": i,
            "start": [r[k] for k in spec.start_key],
            "end": [r[k] for k in spec.end_key],
            "props": r,
        }
        for i, r in enumerate(rows)
    ]
    return query, payload


class Neo4jSink:
    def __init__(self, driver: Driver, database: str | None = None) -> None:
        self.driver = driver
        self.database = database

    def _write(self, query: str, rows: list[Row], column: str) -> int:
        def work(tx: ManagedTransaction) -> int:
            record = tx.run(query, rows=rows).single()
            return int(record[column]) if record else 0

        with self.driver.session(database=self.database) as session:
            return session.execute_write(work)

    def ensure_schema(self, targets: Iterable[SchemaTarget], mode: str) -> None:
        if mode == "none":
            return
        with self.driver.session(database=self.database) as session:
            for label, keys in targets:
                query = cypher.schema_query(mode, label, keys)  # type: ignore[arg-type]
                logger.info("Schema: %s", query)
                session.run(query).consume()

    def write_nodes(self, spec: NodeSpec, rows: list[Row]) -> int:
        if not rows:
            return 0
        query, payload = node_payload(spec, rows)
        return self._write(query, payload, "written")

    def write_relationships(self, spec: RelationSpec, rows: list[Row]) -> int:
        if not rows:
            return 0
        query, payload = relationship_payload(spec, rows)
        return self._write(query, payload, "matched")

    def close(self) -> None:
        self.driver.close()


class DryRunSink:
    """Builds the statements but writes nothing; every row counts as written."""

    def ensure_schema(self, targets: Iterable[SchemaTarget], mode: str) -> None:
        if mode == "none":
            return
        for label, keys in targets:
            logger.info("[dry-run] %s", cypher.schema_query(mode, label, keys))  # type: ignore[arg-type]

    def write_nodes(self, spec: NodeSpec, rows: list[Row]) -> int:
        if rows:
            query, _ = node_payload(spec, rows)
            logger.debug("[dry-run] %d row(s):\n%s", len(rows), query)
        return len(rows)

    def write_relationships(self, spec: RelationSpec, rows: list[Row]) -> int:
        if rows:
            query, _ = relationship_payload(spec, rows)
            logger.debug("[dry-run] %d row(s):\n%s", len(rows), query)
        return len(rows)

    def close(self) -> None:
        pass
