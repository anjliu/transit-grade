"""Command line entry point: `transit-grade-pipeline {ingest,build,run}`."""

from __future__ import annotations

import argparse
import logging
import os
import subprocess
import sys
from pathlib import Path

from transit_grade.pipeline.ingest import clear_lake, ingest_gtfs, ingest_realtime

DBT_DIR = Path(__file__).resolve().parents[3] / "dbt"
# Outside the repo so every branch reads the same local copy of the production archive.
DEFAULT_ARCHIVE = Path.home() / "transit-grade-data" / "prod"


def build(lake: Path, database: Path, dbt_dir: Path = DBT_DIR) -> int:
    """Run dbt models and data tests into the DuckDB file."""
    database.parent.mkdir(parents=True, exist_ok=True)
    env = os.environ | {
        "TRANSIT_GRADE_LAKE": str(lake.resolve()),
        "TRANSIT_GRADE_DB": str(database.resolve()),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        "DBT_TARGET_PATH": str(database.resolve().parent / "dbt" / "target"),
        "DBT_LOG_PATH": str(database.resolve().parent / "dbt" / "logs"),
    }
    dbt = Path(sys.executable).with_name("dbt")
    command = [str(dbt), "build", "--project-dir", str(dbt_dir), "--profiles-dir", str(dbt_dir)]
    return subprocess.run(command, env=env, check=False).returncode


def main() -> None:
    parser = argparse.ArgumentParser(prog="transit-grade-pipeline", description=__doc__)
    parser.add_argument("command", choices=["ingest", "build", "run"])
    parser.add_argument("--archive", type=Path, default=DEFAULT_ARCHIVE)
    parser.add_argument("--lake", type=Path, default=Path("data/lake"))
    parser.add_argument("--database", type=Path, default=Path("data/transit_grade.duckdb"))
    parser.add_argument("--date", help="only ingest this UTC date (YYYY-MM-DD)")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--rebuild", action="store_true", help="delete derived Parquet first")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    if args.command in ("ingest", "run"):
        if args.rebuild:
            clear_lake(args.lake)
        ingest_gtfs(args.archive, args.lake)
        ingest_realtime(args.archive, args.lake, date=args.date, workers=args.workers)
    if args.command in ("build", "run"):
        sys.exit(build(args.lake, args.database))


if __name__ == "__main__":
    main()
