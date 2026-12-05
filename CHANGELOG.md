# Changelog

## 2.1.0

### Added
- Incremental sync (`incremental: {column, lookback}`): each run reads only the rows whose column is between the last run's watermark (minus `lookback`) and the maximum taken when the run starts; watermarks are kept in `state/<config>.sync.json` (`--state-dir`). The first run, or `--full`, reads everything. All windows are fixed before anything is written, relationships first, so a relationship row is never read in a run that misses its nodes. `--resume` keeps the window of the interrupted run.
- Soft deletes (`delete_when`): source rows matching the conditions are removed from the graph (`DETACH DELETE` for nodes) instead of written; counted as `deleted`. Verification reports such rows still in the graph as `undeleted`.
- Hard deletes (`hard_deletes: true` and `--sync-deletes`): after importing, keys in the graph that the source no longer has are deleted, relationship types first. The sweep refuses to run when the source has no rows or when more than `--max-delete-ratio` (default 0.5) of a label/type would go (exit code 1). Deleted keys are listed in `logs/<config>.deletes.jsonl`; `--dry-run --sync-deletes` only lists them.
- `deduplicates` keeps the last row of a key in the whole source, not only in its page. When page-by-page processing would differ (the merge key is not part of `deduplicates`, `map_create_mode: create`, or `remove_empty_rows` after `deduplicates`), the source is scanned once first to find the last row (by primary key) of every key; import, verification and the deletion sweep all use it.
- `yaml/demo.yaml`: the relation spec deduplicates on 客戶編碼 like the node specs (then drops it with `filter_column`), so a superseded row writes no relationship.
- `examples/` demo table has `updated_at` (`ON UPDATE CURRENT_TIMESTAMP`) and `is_deleted` columns.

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
- Bad-row isolation: when Neo4j (or the driver) refuses a batch because of the values of some rows, the batch is split until those rows are found; the others are written and the refused ones go to `logs/<config>.rejects.jsonl`. A page where every row fails is reported as a configuration problem instead. `--max-rejects N` stops the import beyond N refused rows.
- Verification (`--verify`, `--verify-only`): reads the source again and checks every node and relationship in Neo4j, reporting missing, unmatched, mismatched and duplicated keys to `logs/<config>.verify.jsonl`.
- Parallel processing (`--workers N`) for import and verification: the groups of a phase and the specs of a page run concurrently and the next page is read while the current one is written. Nodes still all come before relationships; merges into the same label (without unique constraints) and into the same relationship type are serialized, so parallel runs create no duplicates. At most N Neo4j transactions run at once.
- Verification compares in Neo4j and returns only the rows with a problem, instead of every node's properties (faster, and no GIL contention when parallel).
- Exit code 3 when the run finished but data did not reach the graph (rejected rows, relationships without end nodes, or verification differences).
- `mysql2neo4j` command (argparse): `--dry-run`, `--batch-size`, `--only`, `--resume`, `--log-dir`, `--log-level`, `--env-file`, `--retries`; exit codes 0 / 1 / 2.
- Checkpoints in `logs/<config>.checkpoint.json` and `--resume`.
- Retries with exponential backoff, only for transient errors (lost connections, deadlocks, Neo4j unavailable).
- Strict YAML validation (pydantic); `schema_mode: index | constraint | none`; `ne` and `in` conditions; several SQL environments via prefixed variables.
- Per-spec statistics (read / filtered / skipped / written / unmatched).
- Examples (`examples/`), `docker-compose.yml`, unit and integration tests, ruff, mypy, GitHub Actions CI, `pyproject.toml` and locked `requirements*.txt`.

### Changed
- py2neo (unmaintained) replaced by the official `neo4j` driver; pandas removed.
- Dead code removed: CSV readers, `settings/`, `models/logFormatter`, unused factory classes.
