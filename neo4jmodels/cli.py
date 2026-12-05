"""Command line entry point: ``mysql2neo4j CONFIG [options]``."""

from __future__ import annotations

import argparse
import hashlib
import logging
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from neo4jmodels import __version__
from neo4jmodels.checkpoint import Checkpoint
from neo4jmodels.config import ImportConfig, load_config
from neo4jmodels.env import load_neo4j_env, load_sql_env
from neo4jmodels.errors import ConfigError
from neo4jmodels.pipeline import PHASES, Importer, Phase
from neo4jmodels.rejects import RejectLimitExceeded, RejectLog
from neo4jmodels.sink import DryRunSink, Neo4jSink, Sink
from neo4jmodels.source import SourceRegistry
from neo4jmodels.state import WatermarkStore
from neo4jmodels.sync import DeleteSweeper
from neo4jmodels.verify import Neo4jGraphReader, Verifier, VerifyReport

logger = logging.getLogger("mysql2neo4j")

EXIT_OK, EXIT_FAILED, EXIT_CONFIG, EXIT_PROBLEMS = 0, 1, 2, 3
LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mysql2neo4j",
        description="Import MySQL tables into Neo4j as described by a YAML file.",
        epilog="Exit codes: 0 success, 1 failed (or a deletion sweep refused), 2 configuration error, "
        "3 finished with rejected/unmatched rows or verification differences.",
    )
    parser.add_argument("config", type=Path, help="YAML import configuration")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="read and transform, write nothing to Neo4j")
    mode.add_argument("--verify-only", action="store_true", help="only compare the graph with the source")
    parser.add_argument(
        "--verify", action="store_true", help="compare the graph with the source after importing"
    )
    parser.add_argument("--batch-size", type=int, help="rows per page (overrides 'limit' in the YAML)")
    parser.add_argument("--only", choices=PHASES, help="import (or verify) only nodes or only relations")
    parser.add_argument("--resume", action="store_true", help="continue from the last checkpoint")
    parser.add_argument(
        "--full", action="store_true", help="read every row, ignoring the watermarks of incremental specs"
    )
    parser.add_argument(
        "--sync-deletes",
        action="store_true",
        help="after importing, delete from the graph what the source no longer has "
        "(labels/types of specs with hard_deletes); with --dry-run only report it",
    )
    parser.add_argument(
        "--max-delete-ratio",
        type=float,
        default=0.5,
        help="refuse a sweep that would delete more than this share of a label/type (default: 0.5)",
    )
    parser.add_argument(
        "--max-rejects", type=int, help="stop when more rows than this are rejected (default: no limit)"
    )
    parser.add_argument(
        "--log-dir", type=Path, default=Path("logs"), help="folder for logs, checkpoints and reports"
    )
    parser.add_argument(
        "--state-dir",
        type=Path,
        default=Path("state"),
        help="folder for the watermarks of incremental sync (default: state)",
    )
    parser.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    parser.add_argument("--env-file", type=Path, default=Path(".env"), help="dotenv file (default: .env)")
    parser.add_argument("--retries", type=int, default=5, help="attempts for transient errors (default: 5)")
    parser.add_argument(
        "--workers",
        type=int,
        default=1,
        help="parallel workers (default: 1, sequential); specs writing the same label "
        "or relationship type still run one after another",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    return parser


def setup_logging(log_file: Path, level: str) -> None:
    log_file.parent.mkdir(parents=True, exist_ok=True)
    handlers: list[logging.Handler] = [
        logging.FileHandler(log_file, encoding="utf-8"),
        logging.StreamHandler(sys.stderr),
    ]
    logging.basicConfig(level=level, format=LOG_FORMAT, handlers=handlers, force=True)
    logging.getLogger("neo4j").setLevel(logging.WARNING)


def _registry(config: ImportConfig, workers: int) -> SourceRegistry:
    names = dict.fromkeys(spec.env for spec in [*config.nodes, *config.relations])
    envs = {name: load_sql_env(name) for name in names}
    return SourceRegistry(envs, pool_size=max(2, workers))


def _connect_neo4j() -> tuple[Any, str | None]:
    from neo4j import GraphDatabase

    env = load_neo4j_env()
    driver = GraphDatabase.driver(env.neo_conn, auth=(env.neo_account, env.neo_token.get_secret_value()))
    try:
        driver.verify_connectivity()
    except Exception:
        driver.close()
        raise
    logger.info("Connected to Neo4j at %s as %s", env.neo_conn, env.neo_account)
    return driver, env.neo_database


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.batch_size is not None and args.batch_size <= 0:
        parser.error("--batch-size must be positive")
    if args.workers < 1:
        parser.error("--workers must be at least 1")
    if args.max_rejects is not None and args.max_rejects < 0:
        parser.error("--max-rejects must not be negative")
    if args.verify and (args.dry_run or args.verify_only):
        parser.error("--verify cannot be combined with --dry-run or --verify-only")
    if args.verify_only and (args.sync_deletes or args.full):
        parser.error("--sync-deletes and --full cannot be combined with --verify-only")
    if not 0 < args.max_delete_ratio <= 1:
        parser.error("--max-delete-ratio must be greater than 0 and at most 1")

    stem = args.config.stem
    setup_logging(args.log_dir / f"{stem}.log", args.log_level)
    if args.env_file.exists():
        load_dotenv(args.env_file)

    phases: tuple[Phase, ...] = (args.only,) if args.only else PHASES
    importing = not args.verify_only
    verifying = args.verify or args.verify_only
    registry: SourceRegistry | None = None
    driver: Any = None
    rejects: RejectLog | None = None
    report: VerifyReport | None = None
    import_problems = verify_problems = sweeps_refused = 0
    try:
        config = load_config(args.config)
        registry = _registry(config, args.workers)
        database: str | None = None
        if not args.dry_run or args.sync_deletes:
            driver, database = _connect_neo4j()

        if importing:
            config_hash = hashlib.sha256(args.config.read_bytes()).hexdigest()
            checkpoint_path = None if args.dry_run else args.log_dir / f"{stem}.checkpoint.json"
            checkpoint = Checkpoint.open(checkpoint_path, config_hash, args.resume)
            rejects_path = None if args.dry_run else args.log_dir / f"{stem}.rejects.jsonl"
            rejects = RejectLog(rejects_path, append=args.resume, max_rejects=args.max_rejects)
            sink: Sink = DryRunSink() if args.dry_run else Neo4jSink(driver, database)
            watermarks = WatermarkStore(args.state_dir / f"{stem}.sync.json", persist=not args.dry_run)
            importer = Importer(
                config,
                registry,
                sink,
                checkpoint,
                rejects,
                batch_size=args.batch_size,
                retry_attempts=args.retries,
                workers=args.workers,
                watermarks=watermarks,
                full=args.full,
            )
            logger.info(
                "Import started: file=%s phases=%s dry_run=%s", args.config, ",".join(phases), args.dry_run
            )
            stats = importer.run(phases)
            for item in stats.values():
                logger.info("  %s", item.summary())
            checkpoint.clear()
            import_problems = sum(s.problems for s in stats.values())
            if rejects.count:
                logger.warning("%d row(s) rejected; details in %s", rejects.count, rejects_path)
            status = "completed_with_problems" if import_problems else "success"
            log = logger.warning if import_problems else logger.info
            log("Import finished: file=%s status=%s", args.config, status)

        if args.sync_deletes:
            sweeps_refused = _sync_deletes(args, config, registry, driver, database, phases, sink)

        if verifying:
            report_path = args.log_dir / f"{stem}.verify.jsonl"
            report = VerifyReport(report_path)
            verifier = Verifier(
                config,
                registry,
                Neo4jGraphReader(driver, database),
                report,
                batch_size=args.batch_size,
                retry_attempts=args.retries,
                workers=args.workers,
            )
            logger.info("Verification started: file=%s phases=%s", args.config, ",".join(phases))
            results = verifier.run(phases)
            verify_problems = sum(s.problems for s in results.values())
            if verify_problems:
                logger.warning(
                    "Verification found %d difference(s); details in %s", verify_problems, report_path
                )
            else:
                logger.info("Verification passed: the graph matches the source")
    except ConfigError as exc:
        logger.error("Configuration error: %s", exc)
        return EXIT_CONFIG
    except KeyboardInterrupt:
        logger.error("Interrupted; rerun with --resume to continue")
        return EXIT_FAILED
    except RejectLimitExceeded as exc:
        logger.error("Import stopped: %s; rerun with --resume after fixing the data", exc)
        return EXIT_FAILED
    except Exception:
        logger.exception("Failed: file=%s; rerun with --resume to continue an import", args.config)
        return EXIT_FAILED
    finally:
        for closable in (rejects, report, driver, registry):
            if closable is not None:
                (closable.dispose if isinstance(closable, SourceRegistry) else closable.close)()

    if sweeps_refused:
        return EXIT_FAILED
    if import_problems or verify_problems:
        return EXIT_PROBLEMS
    return EXIT_OK


def _sync_deletes(
    args: argparse.Namespace,
    config: ImportConfig,
    registry: SourceRegistry,
    driver: Any,
    database: str | None,
    phases: tuple[Phase, ...],
    sink: Sink,
) -> int:
    """Run the deletion sweep; return the number of labels/types it refused to sweep."""
    if not any(spec.hard_deletes for spec in [*config.nodes, *config.relations]):
        logger.warning("--sync-deletes: no spec has hard_deletes: true; nothing to sweep")
        return 0
    log_path = args.log_dir / f"{args.config.stem}.deletes.jsonl"
    log = VerifyReport(log_path)
    try:
        sweeper = DeleteSweeper(
            config,
            registry,
            Neo4jGraphReader(driver, database),
            sink,
            log,
            batch_size=args.batch_size,
            retry_attempts=args.retries,
            max_ratio=args.max_delete_ratio,
            apply=not args.dry_run,
        )
        logger.info("Deletion sweep started: file=%s dry_run=%s", args.config, args.dry_run)
        results = sweeper.run(phases)
    finally:
        log.close()
    for item in results:
        logger.info("  %s", item.summary())
    refused = sum(1 for item in results if item.refused)
    if refused:
        logger.error("Deletion sweep refused for %d label(s)/type(s); nothing deleted there", refused)
    elif any(item.stale for item in results):
        logger.info("Deleted keys are listed in %s", log_path)
    return refused


if __name__ == "__main__":
    sys.exit(main())
