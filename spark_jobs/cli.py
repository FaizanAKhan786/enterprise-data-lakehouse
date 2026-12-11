"""CLI entrypoint for running PySpark + Delta Lake medallion pipelines."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from config import configure_logging, get_settings
from spark_jobs.pipeline import run_medallion_pipeline


def main() -> None:
    parser = argparse.ArgumentParser(description="Run PySpark + Delta Lake medallion pipelines.")
    parser.add_argument(
        "--stage",
        choices=("bronze", "silver", "gold", "all"),
        default="all",
        help="Medallion stage to execute.",
    )
    parser.add_argument("--landing-dir", type=Path, default=None)
    parser.add_argument("--bronze-dir", type=Path, default=None)
    parser.add_argument("--silver-dir", type=Path, default=None)
    parser.add_argument("--gold-dir", type=Path, default=None)
    parser.add_argument("--entities", nargs="+", default=None)
    parser.add_argument(
        "--no-broadcast-joins",
        action="store_true",
        help="Disable broadcast join optimization in Gold aggregations (for benchmarking).",
    )
    args = parser.parse_args()

    settings = get_settings()
    settings.ensure_data_directories()
    configure_logging(settings.log_level, settings.log_format)

    summary = run_medallion_pipeline(
        landing_dir=args.landing_dir or (settings.lakehouse_base_dir / "landing"),
        bronze_dir=args.bronze_dir or settings.bronze_dir,
        silver_dir=args.silver_dir or settings.silver_dir,
        gold_dir=args.gold_dir or settings.gold_dir,
        stage=args.stage,
        entities=args.entities,
        use_broadcast_joins=not args.no_broadcast_joins,
    )
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
