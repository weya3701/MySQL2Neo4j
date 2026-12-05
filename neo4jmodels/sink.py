"""Writes nodes and relationships to Neo4j (or only logs them, in a dry run)."""

from __future__ import annotations

import logging
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any, Protocol

from neo4j import Driver, ManagedTransaction

from neo4jmodels import cypher
from neo4jmodels.config import NodeSpec, RelationSpec

logger = logging.getLogger(__name__)

Row = dict[str, Any]
SchemaTarget = tuple[str, tuple[str, ...]]
#: ``(start key values, end key values)`` of a relationship.
Pair = tuple[list[Any], list[Any]]


@dataclass(frozen=True)
class NodeTarget:
    """Nodes identified by a label and key properties."""

    label: str
    keys: tuple[str, ...]

    @classmethod
    def of(cls, spec: NodeSpec) -> NodeTarget:
        return cls(spec.label, tuple(spec.key_properties))

    def __str__(self) -> str:
        return f"(:{self.label} {{{', '.join(self.keys)}}})"


@dataclass(frozen=True)
class RelTarget:
    """Relationships identified by their type and the keys of their end nodes."""

    rel_type: str
    start_label: str
    start_keys: tuple[str, ...]
    end_label: str
    end_keys: tuple[str, ...]

    @classmethod
    def of(cls, spec: RelationSpec) -> RelTarget:
        start, end = spec.start_node_key, spec.end_node_key
        return cls(spec.relation_name, start[0], tuple(start[1:]), end[0], tuple(end[1:]))

    @property
    def query_args(self) -> tuple[str, str, tuple[str, ...], str, tuple[str, ...]]:
        return (self.rel_type, self.start_label, self.start_keys, self.end_label, self.end_keys)

    def __str__(self) -> str:
        return f"(:{self.start_label})-[:{self.rel_type}]->(:{self.end_label})"


class Sink(Protocol):
    def ensure_schema(self, targets: Iterable[SchemaTarget], mode: str) -> None: ...

    def write_nodes(self, spec: NodeSpec, rows: list[Row]) -> int: ...

    def write_relationships(self, spec: RelationSpec, rows: list[Row]) -> int: ...

    def delete_nodes(self, target: NodeTarget, keys: list[list[Any]]) -> int: ...

    def delete_relationships(self, target: RelTarget, pairs: list[Pair]) -> int: ...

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

    def _write(self, query: str, rows: list[Any], column: str, param: str = "rows") -> int:
        def work(tx: ManagedTransaction) -> int:
            record = tx.run(query, {param: rows}).single()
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

    def delete_nodes(self, target: NodeTarget, keys: list[list[Any]]) -> int:
        if not keys:
            return 0
        return self._write(cypher.delete_nodes_query(target.label, target.keys), keys, "deleted", "keys")

    def delete_relationships(self, target: RelTarget, pairs: list[Pair]) -> int:
        if not pairs:
            return 0
        payload = [{"start": start, "end": end} for start, end in pairs]
        return self._write(cypher.delete_relationships_query(*target.query_args), payload, "deleted")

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

    def delete_nodes(self, target: NodeTarget, keys: list[list[Any]]) -> int:
        if keys:
            logger.debug("[dry-run] delete %d node(s) %s", len(keys), target)
        return len(keys)

    def delete_relationships(self, target: RelTarget, pairs: list[Pair]) -> int:
        if pairs:
            logger.debug("[dry-run] delete %d relationship(s) %s", len(pairs), target)
        return len(pairs)

    def close(self) -> None:
        pass
