"""Command line entry point: ``mysql2neo4j CONFIG [options]``."""

from __future__ import annotations

import argparse
import hashlib
import logging
import sys
from collections.abc import Sequence
from pathlib import Path

from dotenv import load_dotenv

from neo4jmodels import __version__
from neo4jmodels.checkpoint import Checkpoint
from neo4jmodels.config import ImportConfig, load_config
from neo4jmodels.env import load_neo4j_env, load_sql_env
from neo4jmodels.errors import ConfigError
from neo4jmodels.pipeline import PHASES, Importer, Phase
from neo4jmodels.sink import DryRunSink, Neo4jSink, Sink
from neo4jmodels.source import SourceRegistry

logger = logging.getLogger("mysql2neo4j")

EXIT_OK, EXIT_FAILED, EXIT_CONFIG = 0, 1, 2
LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mysql2neo4j", description="Import MySQL tables into Neo4j as described by a YAML file."
    )
    parser.add_argument("config", type=Path, help="YAML import configuration")
    parser.add_argument("--dry-run", action="store_true", help="read and transform, write nothing to Neo4j")
    parser.add_argument("--batch-size", type=int, help="rows per page (overrides 'limit' in the YAML)")
    parser.add_argument("--only", choices=PHASES, help="import only nodes or only relations")
    parser.add_argument("--resume", action="store_true", help="continue from the last checkpoint")
    parser.add_argument(
        "--log-dir", type=Path, default=Path("logs"), help="log and checkpoint folder (default: logs)"
    )
    parser.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    parser.add_argument("--env-file", type=Path, default=Path(".env"), help="dotenv file (default: .env)")
    parser.add_argument("--retries", type=int, default=5, help="attempts for transient errors (default: 5)")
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


def _sql_envs(config: ImportConfig) -> SourceRegistry:
    names = dict.fromkeys(spec.env for spec in [*config.nodes, *config.relations])
    return SourceRegistry({name: load_sql_env(name) for name in names})


def _sink(dry_run: bool) -> Sink:
    if dry_run:
        return DryRunSink()
    from neo4j import GraphDatabase

    env = load_neo4j_env()
    driver = GraphDatabase.driver(env.neo_conn, auth=(env.neo_account, env.neo_token.get_secret_value()))
    try:
        driver.verify_connectivity()
    except Exception:
        driver.close()
        raise
    logger.info("Connected to Neo4j at %s as %s", env.neo_conn, env.neo_account)
    return Neo4jSink(driver, env.neo_database)


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.batch_size is not None and args.batch_size <= 0:
        build_parser().error("--batch-size must be positive")
    stem = args.config.stem
    setup_logging(args.log_dir / f"{stem}.log", args.log_level)
    if args.env_file.exists():
        load_dotenv(args.env_file)

    phases: tuple[Phase, ...] = (args.only,) if args.only else PHASES
    registry: SourceRegistry | None = None
    sink: Sink | None = None
    try:
        config = load_config(args.config)
        config_hash = hashlib.sha256(args.config.read_bytes()).hexdigest()
        checkpoint_path = None if args.dry_run else args.log_dir / f"{stem}.checkpoint.json"
        checkpoint = Checkpoint.open(checkpoint_path, config_hash, args.resume)
        registry = _sql_envs(config)
        sink = _sink(args.dry_run)
        importer = Importer(
            config, registry, sink, checkpoint, batch_size=args.batch_size, retry_attempts=args.retries
        )
        logger.info(
            "Import started: file=%s phases=%s dry_run=%s", args.config, ",".join(phases), args.dry_run
        )
        stats = importer.run(phases)
    except ConfigError as exc:
        logger.error("Configuration error: %s", exc)
        return EXIT_CONFIG
    except KeyboardInterrupt:
        logger.error("Interrupted; rerun with --resume to continue")
        return EXIT_FAILED
    except Exception:
        logger.exception("Import failed: file=%s; rerun with --resume to continue", args.config)
        return EXIT_FAILED
    finally:
        if sink is not None:
            sink.close()
        if registry is not None:
            registry.dispose()

    for item in stats.values():
        logger.info("  %s", item.summary())
    checkpoint.clear()
    logger.info("Import finished: file=%s status=success", args.config)
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
