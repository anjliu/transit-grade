"""Command line entry point: `transit-grade-pipeline {ingest,build,run}`."""

from __future__ import annotations

import argparse
import logging
import os
import subprocess
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from transit_grade.pipeline.ingest import clear_lake, ingest_gtfs, ingest_realtime

DBT_DIR = Path(__file__).resolve().parents[3] / "dbt"
# Outside the repo so every branch reads the same local copy of the production archive.
DEFAULT_ARCHIVE = Path.home() / "transit-grade-data" / "prod"
DEFAULT_LAKE = Path("data/lake")
DEFAULT_DATABASE = Path("data/transit_grade.duckdb")
# Keep in sync with dbt vars.incremental_lookback_hours.
INCREMENTAL_LOOKBACK_HOURS = 48


@dataclass(frozen=True)
class PipelinePaths:
    """Resolved archive and output locations for one pipeline target."""

    target: str
    archive: Path | None
    lake: Path
    database: Path
    dbt_target_path: Path
    dbt_log_path: Path


def hour_start(partition: str) -> datetime:
    """Parse a lake partition such as date=2026-12-28/hour=17 into a UTC hour start."""
    date_part, hour_part = partition.split("/")
    return datetime.strptime(
        f"{date_part.removeprefix('date=')} {hour_part.removeprefix('hour=')}",
        "%Y-%m-%d %H",
    ).replace(tzinfo=UTC)


def needs_full_refresh(
    written_hours: list[str],
    *,
    gtfs_written: int = 0,
    rebuild: bool = False,
    now: datetime | None = None,
) -> bool:
    """Older rewritten hours and new schedules are outside the incremental lookback."""
    if rebuild or gtfs_written:
        return True
    cutoff = (now or datetime.now(UTC)) - timedelta(hours=INCREMENTAL_LOOKBACK_HOURS)
    return any(hour_start(partition) < cutoff for partition in written_hours)


def _resolved(path: Path) -> Path:
    return path.expanduser().resolve()


def _paths_conflict(left: Path, right: Path) -> bool:
    return _resolved(left) != _resolved(right)


def _is_within(path: Path, parent: Path) -> bool:
    return _resolved(path).is_relative_to(_resolved(parent))


def _require_absolute(path: Path, label: str) -> Path:
    expanded = path.expanduser()
    if not expanded.is_absolute():
        raise ValueError(f"{label} must be an absolute path")
    return expanded


def resolve_pipeline_paths(
    *,
    command: str,
    target: str,
    archive: Path | None,
    lake: Path | None,
    database: Path | None,
    environ: Mapping[str, str] | None = None,
) -> PipelinePaths:
    """Resolve isolated paths for `dev` or `prod`. The target is never inferred."""
    env = os.environ if environ is None else environ
    if target == "dev":
        resolved_archive = archive if archive is not None else DEFAULT_ARCHIVE
        resolved_lake = lake if lake is not None else DEFAULT_LAKE
        resolved_database = database if database is not None else DEFAULT_DATABASE
        return PipelinePaths(
            target="dev",
            archive=resolved_archive,
            lake=resolved_lake,
            database=resolved_database,
            dbt_target_path=resolved_database.parent / "dbt" / "target",
            dbt_log_path=resolved_database.parent / "dbt" / "logs",
        )

    if target != "prod":
        raise ValueError(f"unknown target {target!r}")

    root_value = env.get("TRANSIT_GRADE_PROD_ROOT")
    if not root_value:
        raise ValueError("TRANSIT_GRADE_PROD_ROOT is required for --target prod")
    root = _require_absolute(Path(root_value), "TRANSIT_GRADE_PROD_ROOT")
    prod_lake = root / "lake"
    prod_database = root / "transit_grade.duckdb"
    default_lake = DEFAULT_LAKE
    default_database = DEFAULT_DATABASE

    if lake is not None and _paths_conflict(lake, prod_lake):
        raise ValueError(
            "--lake conflicts with the production lake derived from TRANSIT_GRADE_PROD_ROOT"
        )
    if database is not None and _paths_conflict(database, prod_database):
        raise ValueError(
            "--database conflicts with the production database derived from TRANSIT_GRADE_PROD_ROOT"
        )
    env_lake = env.get("TRANSIT_GRADE_LAKE")
    if env_lake and _paths_conflict(Path(env_lake), prod_lake):
        raise ValueError("TRANSIT_GRADE_LAKE conflicts with the production lake")
    env_db = env.get("TRANSIT_GRADE_DB")
    if env_db and _paths_conflict(Path(env_db), prod_database):
        raise ValueError("TRANSIT_GRADE_DB conflicts with the production database")
    if not _paths_conflict(prod_lake, default_lake) or not _paths_conflict(
        prod_database, default_database
    ):
        raise ValueError("production outputs must stay isolated from the default local paths")

    resolved_archive: Path | None = archive
    if command in ("ingest", "run"):
        if archive is None:
            raise ValueError("--archive is required for production ingest")
        resolved_archive = _require_absolute(archive, "--archive")
        if _is_within(prod_lake, resolved_archive) or _is_within(prod_database, resolved_archive):
            raise ValueError("production outputs must stay outside the read-only archive")
    elif archive is not None:
        resolved_archive = archive.expanduser()

    return PipelinePaths(
        target="prod",
        archive=resolved_archive,
        lake=prod_lake,
        database=prod_database,
        dbt_target_path=root / "dbt" / "target",
        dbt_log_path=root / "dbt" / "logs",
    )


def build(
    lake: Path,
    database: Path,
    dbt_dir: Path = DBT_DIR,
    *,
    full_refresh: bool = False,
    target: str = "dev",
    dbt_target_path: Path | None = None,
    dbt_log_path: Path | None = None,
    prod_root: Path | None = None,
) -> int:
    """Run dbt models and data tests into the DuckDB file."""
    database.parent.mkdir(parents=True, exist_ok=True)
    env = os.environ | {
        "TRANSIT_GRADE_LAKE": str(lake.resolve()),
        "TRANSIT_GRADE_DB": str(database.resolve()),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        "DBT_TARGET_PATH": str(dbt_target_path or database.resolve().parent / "dbt" / "target"),
        "DBT_LOG_PATH": str(dbt_log_path or database.resolve().parent / "dbt" / "logs"),
    }
    if prod_root is not None:
        env["TRANSIT_GRADE_PROD_ROOT"] = str(prod_root.resolve())
    dbt = Path(sys.executable).with_name("dbt")
    command = [
        str(dbt),
        "build",
        "--project-dir",
        str(dbt_dir),
        "--profiles-dir",
        str(dbt_dir),
        "--target",
        target,
    ]
    if full_refresh:
        command.append("--full-refresh")
    return subprocess.run(command, env=env, check=False).returncode


def main() -> None:
    parser = argparse.ArgumentParser(prog="transit-grade-pipeline", description=__doc__)
    parser.add_argument("command", choices=["ingest", "build", "run"])
    parser.add_argument(
        "--target",
        choices=["dev", "prod"],
        default="dev",
        help="dbt and storage target; defaults to dev and is never inferred",
    )
    parser.add_argument("--archive", type=Path, default=None)
    parser.add_argument("--lake", type=Path, default=None)
    parser.add_argument("--database", type=Path, default=None)
    parser.add_argument("--date", help="only ingest this UTC date (YYYY-MM-DD)")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--rebuild", action="store_true", help="delete derived Parquet first")
    parser.add_argument(
        "--full-refresh",
        action="store_true",
        help="rebuild incremental fact tables from the whole lake",
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    try:
        paths = resolve_pipeline_paths(
            command=args.command,
            target=args.target,
            archive=args.archive,
            lake=args.lake,
            database=args.database,
        )
    except ValueError as error:
        logging.error("%s", error)
        sys.exit(2)

    written_hours: list[str] = []
    gtfs_written = 0
    if args.command in ("ingest", "run"):
        if paths.archive is None:
            logging.error("archive path is required")
            sys.exit(2)
        if args.rebuild:
            clear_lake(paths.lake)
        gtfs_written = ingest_gtfs(paths.archive, paths.lake)
        written_hours = ingest_realtime(
            paths.archive, paths.lake, date=args.date, workers=args.workers
        )
    if args.command in ("build", "run"):
        full_refresh = args.full_refresh or (
            args.command == "run"
            and needs_full_refresh(
                written_hours, gtfs_written=gtfs_written, rebuild=args.rebuild
            )
        )
        if full_refresh:
            logging.info("Full-refreshing incremental fact tables")
        sys.exit(
            build(
                paths.lake,
                paths.database,
                full_refresh=full_refresh,
                target=paths.target,
                dbt_target_path=paths.dbt_target_path,
                dbt_log_path=paths.dbt_log_path,
                prod_root=paths.database.parent if paths.target == "prod" else None,
            )
        )


if __name__ == "__main__":
    main()
