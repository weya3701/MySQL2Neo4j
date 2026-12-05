# Changelog

## 2.0.0

Full rewrite. See "從 1.x 升級" in README.md for migration notes.

### Fixed
- Relationships are written after all nodes, so those whose end nodes came from a later page are no longer lost; relationships that still find no end node are counted and logged.
- Stable pagination: keyset (`WHERE pk > :last ORDER BY pk`) for single-column keys, ordered OFFSET for composite keys. Rows are no longer skipped or duplicated between pages.
- `map_create_mode: create` now works for nodes and relationships.
- Log timestamps reflect the time of each message (they were fixed at import time).
- `Model.__setattr__` no longer writes into the class shared by all instances; models without fields convert to `{}`; `Field.column_type` converts values.
- ORM internals (`_sa_instance_state`) no longer reach Neo4j; `DECIMAL` and JSON values are converted to types Neo4j accepts.
- Rows with empty merge / start / end keys are skipped and counted instead of failing the whole page.
- Log file name works for any config path; `logs/` is created when missing.

### Security
- Neo4j credentials are no longer printed; passwords are `SecretStr` and never logged.
- `.env` is git-ignored; `.env.example` added.
- Labels, relationship types and property names are backtick-escaped in every Cypher statement.
- Missing environment variables fail fast with their names.

### Performance
- One SQL engine per environment and one Neo4j driver per run, instead of new ones for every page.
- No `COUNT(*)` per page.
- Specs reading the same source share one query per page; only the needed columns are selected.
- No pandas / JSON round trip; indexes or unique constraints are created once at start-up.

### Added
- `mysql2neo4j` command (argparse): `--dry-run`, `--batch-size`, `--only`, `--resume`, `--log-dir`, `--log-level`, `--env-file`, `--retries`; exit codes 0 / 1 / 2.
- Checkpoints in `logs/<config>.checkpoint.json` and `--resume`.
- Retries with exponential backoff, only for transient errors (lost connections, deadlocks, Neo4j unavailable).
- Strict YAML validation (pydantic); `schema_mode: index | constraint | none`; `ne` and `in` conditions; several SQL environments via prefixed variables.
- Per-spec statistics (read / filtered / skipped / written / unmatched).
- Examples (`examples/`), `docker-compose.yml`, unit and integration tests, ruff, mypy, GitHub Actions CI, `pyproject.toml` and locked `requirements*.txt`.

### Changed
- py2neo (unmaintained) replaced by the official `neo4j` driver; pandas removed.
- Dead code removed: CSV readers, `settings/`, `models/logFormatter`, unused factory classes.
