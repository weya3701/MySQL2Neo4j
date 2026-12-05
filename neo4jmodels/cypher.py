"""Cypher statements. Labels, types and property names are always escaped."""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Literal

SchemaMode = Literal["index", "constraint"]


def escape(name: str) -> str:
    """Quote an identifier with backticks, e.g. ``客戶-其他資訊`` → ``\\`客戶-其他資訊\\```."""
    if not isinstance(name, str) or not name.strip():
        raise ValueError(f"invalid Cypher identifier: {name!r}")
    return "`" + name.replace("`", "``") + "`"


def _map_literal(props: Sequence[str], source: str) -> str:
    return "{" + ", ".join(f"{escape(p)}: {source}[{i}]" for i, p in enumerate(props)) + "}"


def merge_nodes_query(label: str, keys: Sequence[str], extra_labels: Sequence[str]) -> str:
    """``$rows``: list of ``{"key": [key values], "props": {...}}``."""
    lines = [
        "UNWIND $rows AS row",
        f"MERGE (n:{escape(label)} {_map_literal(keys, 'row.key')})",
        "SET n += row.props",
    ]
    if extra_labels:
        lines.append("SET n" + "".join(f":{escape(lb)}" for lb in extra_labels))
    lines.append("RETURN count(n) AS written")
    return "\n".join(lines)


def create_nodes_query(labels: Sequence[str]) -> str:
    """``$rows``: list of ``{"props": {...}}``."""
    label_str = "".join(f":{escape(lb)}" for lb in labels)
    return "\n".join(
        [
            "UNWIND $rows AS row",
            f"CREATE (n{label_str})",
            "SET n = row.props",
            "RETURN count(n) AS written",
        ]
    )


def relationships_query(
    rel_type: str,
    start_label: str,
    start_keys: Sequence[str],
    end_label: str,
    end_keys: Sequence[str],
    mode: Literal["merge", "create"],
) -> str:
    """``$rows``: list of ``{"i": n, "start": [...], "end": [...], "props": {...}}``.

    End nodes are found with ``MATCH``: a row whose end node does not exist
    writes nothing. ``matched`` counts the rows that were written.
    """
    verb = "MERGE" if mode == "merge" else "CREATE"
    return "\n".join(
        [
            "UNWIND $rows AS row",
            f"MATCH (a:{escape(start_label)} {_map_literal(start_keys, 'row.start')})",
            f"MATCH (b:{escape(end_label)} {_map_literal(end_keys, 'row.end')})",
            f"{verb} (a)-[r:{escape(rel_type)}]->(b)",
            "SET r += row.props",
            "RETURN count(DISTINCT row.i) AS matched",
        ]
    )


def schema_name(kind: SchemaMode, label: str, keys: Sequence[str]) -> str:
    raw = "_".join([kind, label, *keys])
    return "m2n_" + re.sub(r"\s+", "_", raw)


def schema_query(kind: SchemaMode, label: str, keys: Sequence[str]) -> str:
    name = escape(schema_name(kind, label, keys))
    props = ", ".join(f"n.{escape(k)}" for k in keys)
    target = f"FOR (n:{escape(label)})"
    if kind == "constraint":
        required = f"({props})" if len(keys) > 1 else props
        return f"CREATE CONSTRAINT {name} IF NOT EXISTS {target} REQUIRE {required} IS UNIQUE"
    return f"CREATE INDEX {name} IF NOT EXISTS {target} ON ({props})"


def _optional_match(var: str, label: str, keys: Sequence[str], source: str) -> str:
    return f"OPTIONAL MATCH ({var}:{escape(label)} {_map_literal(keys, source)})"


def _diff(var: str) -> str:
    """Names of the expected properties (``row.props``) that differ on ``var``; nulls compare equal."""
    return (
        f"[k IN keys(row.props) WHERE NOT coalesce({var}[k] = row.props[k], "
        f"{var}[k] IS NULL AND row.props[k] IS NULL)]"
    )


def verify_nodes_query(label: str, keys: Sequence[str]) -> str:
    """Compare in the database and return only the rows with a problem.

    ``$rows``: list of ``{"i": n, "key": [...], "props": {...}}``. A row is
    returned when its node is missing (``matches = 0``), duplicated
    (``matches > 1``) or has differing properties (``diff``: ``[[name, actual]]``).
    """
    return "\n".join(
        [
            "UNWIND $rows AS row",
            _optional_match("n", label, keys, "row.key"),
            "WITH row, collect(n) AS found",
            "WITH row, size(found) AS matches, found[0] AS n",
            f"WITH row, matches, n, CASE WHEN n IS NULL THEN [] ELSE {_diff('n')} END AS diff",
            "WHERE matches <> 1 OR size(diff) > 0",
            "RETURN row.i AS i, matches, [k IN diff | [k, n[k]]] AS diff",
        ]
    )


def verify_relationships_query(
    rel_type: str,
    start_label: str,
    start_keys: Sequence[str],
    end_label: str,
    end_keys: Sequence[str],
) -> str:
    """Like :func:`verify_nodes_query` for relationships.

    ``$rows``: list of ``{"i": n, "start": [...], "end": [...], "props": {...}}``;
    ``$compare``: whether to compare properties. Also returns rows whose start
    or end node is missing (``has_start``/``has_end``).
    """
    return "\n".join(
        [
            "UNWIND $rows AS row",
            _optional_match("a", start_label, start_keys, "row.start"),
            "WITH row, collect(a) AS starts",
            _optional_match("b", end_label, end_keys, "row.end"),
            "WITH row, starts, collect(b) AS ends",
            "UNWIND (CASE WHEN size(starts) = 0 THEN [null] ELSE starts END) AS a",
            "UNWIND (CASE WHEN size(ends) = 0 THEN [null] ELSE ends END) AS b",
            f"OPTIONAL MATCH (a)-[r:{escape(rel_type)}]->(b)",
            "WITH row, size(starts) > 0 AS has_start, size(ends) > 0 AS has_end, collect(r) AS found",
            "WITH row, has_start, has_end, size(found) AS matches, found[0] AS r",
            "WITH row, has_start, has_end, matches, r,",
            f"     CASE WHEN r IS NULL OR NOT $compare THEN [] ELSE {_diff('r')} END AS diff",
            "WHERE NOT has_start OR NOT has_end OR matches <> 1 OR size(diff) > 0",
            "RETURN row.i AS i, has_start, has_end, matches, [k IN diff | [k, r[k]]] AS diff",
        ]
    )


def count_label_query(label: str) -> str:
    return f"MATCH (n:{escape(label)}) RETURN count(n) AS total"


def count_type_query(rel_type: str) -> str:
    return f"MATCH ()-[r:{escape(rel_type)}]->() RETURN count(r) AS total"


def delete_nodes_query(label: str, keys: Sequence[str]) -> str:
    """``$keys``: list of key value lists. Relationships of the nodes go with them."""
    return "\n".join(
        [
            "UNWIND $keys AS key",
            f"MATCH (n:{escape(label)} {_map_literal(keys, 'key')})",
            "DETACH DELETE n",
            "RETURN count(*) AS deleted",
        ]
    )


def delete_relationships_query(
    rel_type: str,
    start_label: str,
    start_keys: Sequence[str],
    end_label: str,
    end_keys: Sequence[str],
) -> str:
    """``$rows``: list of ``{"start": [...], "end": [...]}``."""
    return "\n".join(
        [
            "UNWIND $rows AS row",
            f"MATCH (:{escape(start_label)} {_map_literal(start_keys, 'row.start')})"
            f"-[r:{escape(rel_type)}]->"
            f"(:{escape(end_label)} {_map_literal(end_keys, 'row.end')})",
            "DELETE r",
            "RETURN count(*) AS deleted",
        ]
    )


def _key_list(var: str, keys: Sequence[str]) -> str:
    return "[" + ", ".join(f"{var}.{escape(k)}" for k in keys) + "]"


def _has_keys(var: str, keys: Sequence[str]) -> str:
    return " AND ".join(f"{var}.{escape(k)} IS NOT NULL" for k in keys)


def node_keys_query(label: str, keys: Sequence[str]) -> str:
    """Key values of every node with the label (nodes missing a key property are not ours)."""
    return f"MATCH (n:{escape(label)}) WHERE {_has_keys('n', keys)} RETURN {_key_list('n', keys)} AS key"


def relationship_keys_query(
    rel_type: str,
    start_label: str,
    start_keys: Sequence[str],
    end_label: str,
    end_keys: Sequence[str],
) -> str:
    return (
        f"MATCH (a:{escape(start_label)})-[:{escape(rel_type)}]->(b:{escape(end_label)}) "
        f"WHERE {_has_keys('a', start_keys)} AND {_has_keys('b', end_keys)} "
        f"RETURN {_key_list('a', start_keys)} AS start, {_key_list('b', end_keys)} AS end"
    )
