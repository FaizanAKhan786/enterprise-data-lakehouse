"""CLI entrypoint for running incremental ingestion pipelines."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from config import configure_logging, get_logger, get_settings
from ingestion.pipeline import IncrementalIngestionPipeline


def main() -> None:
    parser = argparse.ArgumentParser(description="Run incremental enterprise lakehouse ingestion.")
    parser.add_argument(
        "--source-mode",
        choices=("files", "postgres", "hybrid"),
        default="files",
        help="Where to extract core retail entities from.",
    )
    parser.add_argument(
        "--source-dir",
        type=Path,
        default=None,
        help="Directory containing CSV/JSONL source files (defaults to settings.raw_data_dir).",
    )
    parser.add_argument(
        "--landing-dir",
        type=Path,
        default=None,
        help="Target raw landing directory (defaults to data/landing).",
    )
    parser.add_argument(
        "--checkpoint-path",
        type=Path,
        default=None,
        help="JSON checkpoint path (defaults to data/checkpoints/ingestion_watermarks.json).",
    )
    parser.add_argument(
        "--entities",
        nargs="+",
        default=None,
        help="Optional subset of entity names to ingest.",
    )
    parser.add_argument(
        "--lookback-minutes",
        type=int,
        default=60,
        help="Late-arriving overlap lookback window in minutes.",
    )
    parser.add_argument(
        "--full-refresh",
        action="store_true",
        help="Ignore prior watermarks for this run and re-extract all source records.",
    )
    parser.add_argument(
        "--quarantine-invalid",
        action="store_true",
        help="Quarantine schema-invalid records instead of failing fast.",
    )
    parser.add_argument(
        "--include-fx-api",
        action="store_true",
        help="Also fetch optional FX rates from the public REST API.",
    )
    parser.add_argument(
        "--disable-postgres-audit",
        action="store_true",
        help="Skip PostgreSQL watermark/run-audit mirroring (useful in offline file-only runs).",
    )
    args = parser.parse_args()

    settings = get_settings()
    settings.ensure_data_directories()
    configure_logging(settings.log_level, settings.log_format)
    logger = get_logger(__name__)

    source_dir = args.source_dir or settings.raw_data_dir
    landing_dir = args.landing_dir or (settings.lakehouse_base_dir / "landing")
    checkpoint_path = args.checkpoint_path or (settings.checkpoint_dir / "ingestion_watermarks.json")
    pg_dsn = None if args.disable_postgres_audit else settings.postgres_dsn

    pipeline = IncrementalIngestionPipeline.from_settings(
        source_mode=args.source_mode,
        source_dir=source_dir,
        landing_dir=landing_dir,
        checkpoint_path=checkpoint_path,
        postgres_dsn=pg_dsn,
        lookback_minutes=args.lookback_minutes,
        quarantine_invalid=args.quarantine_invalid,
        include_fx_api=args.include_fx_api,
    )
    results = pipeline.run(entities=args.entities, full_refresh=args.full_refresh)
    summary = [r.to_dict() for r in results]
    logger.info("ingestion_cli_summary", entity_count=len(summary))
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
