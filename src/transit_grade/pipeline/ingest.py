"""Turn the raw archive into silver Parquet. Safe to re-run: unchanged inputs are skipped."""

from __future__ import annotations

import hashlib
import json
import logging
import multiprocessing
import shutil
import tempfile
import zipfile
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from transit_grade.pipeline.decode import HourDecoder

logger = logging.getLogger(__name__)

# Bump when decode output changes so every hour is rebuilt from the raw bundles.
DECODER_VERSION = 1

GTFS_TABLES = (
    "feed_info",
    "routes",
    "trips",
    "stops",
    "stop_times",
    "calendar",
    "calendar_dates",
    "shapes",
)


def _write_parquet(table: pa.Table, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(".parquet.tmp")
    pq.write_table(table, tmp, compression="zstd")
    tmp.replace(dest)


def _fingerprint(bundles: list[Path]) -> str:
    digest = hashlib.sha256(f"v{DECODER_VERSION}".encode())
    for path in bundles:
        digest.update(f"{path.name}:{path.stat().st_size}\n".encode())
    return digest.hexdigest()


def ingest_hour(hour_dir: Path, lake: Path) -> tuple[str, dict[str, int] | None]:
    """Decode one raw date=/hour= folder. Returns None counts when nothing changed."""
    partition = f"{hour_dir.parent.name}/{hour_dir.name}"
    bundles = sorted(hour_dir.glob("*.tar.gz"))
    marker = lake / "_ingested" / f"{partition}.json"
    fingerprint = _fingerprint(bundles)
    if marker.exists() and json.loads(marker.read_text())["fingerprint"] == fingerprint:
        return partition, None

    decoder = HourDecoder()
    for bundle in bundles:
        decoder.add_bundle(bundle)
    counts: dict[str, int] = {}
    for name, table in decoder.tables().items():
        _write_parquet(table, lake / name / partition / "part.parquet")
        counts[name] = table.num_rows

    marker.parent.mkdir(parents=True, exist_ok=True)
    marker.write_text(json.dumps({"fingerprint": fingerprint, "rows": counts}, indent=2) + "\n")
    return partition, counts


def ingest_realtime(
    archive: Path, lake: Path, *, agency: str = "ttc", date: str | None = None, workers: int = 4
) -> list[str]:
    """Ingest changed UTC hours, optionally for one UTC date. Returns written partitions."""
    pattern = f"date={date or '*'}/hour=*"
    hour_dirs = sorted((archive / "raw" / f"agency={agency}").glob(pattern))
    written: list[str] = []
    # Spawn, not fork: pyarrow and duckdb start threads, and forking those can deadlock.
    context = multiprocessing.get_context("spawn")
    with ProcessPoolExecutor(max_workers=workers, mp_context=context) as pool:
        for partition, counts in pool.map(ingest_hour, hour_dirs, [lake] * len(hour_dirs)):
            if counts is None:
                logger.info("Unchanged %s", partition)
            else:
                written.append(partition)
                logger.info("Ingested %s %s", partition, counts)
    return written


def ingest_gtfs(archive: Path, lake: Path, *, agency: str = "ttc") -> int:
    """Convert each archived GTFS zip to Parquet once. Values stay as text; dbt casts them."""
    written = 0
    for meta_path in sorted((archive / "gtfs" / f"agency={agency}").glob("*/*/metadata.json")):
        meta = json.loads(meta_path.read_text())
        version = f"gtfs_feed={meta['feed']}/gtfs_sha={meta['sha256'][:12]}"
        marker = lake / "_ingested" / "gtfs" / f"{version}.json"
        if marker.exists():
            continue
        with tempfile.TemporaryDirectory() as tmp, duckdb.connect() as con:
            with zipfile.ZipFile(meta_path.parent / meta["filename"]) as archive_zip:
                present = set(archive_zip.namelist())
                for table in GTFS_TABLES:
                    if f"{table}.txt" not in present:
                        raise ValueError(f"{meta['filename']} is missing {table}.txt")
                    archive_zip.extract(f"{table}.txt", tmp)
            for table in GTFS_TABLES:
                dest = lake / "gtfs" / table / version / "part.parquet"
                dest.parent.mkdir(parents=True, exist_ok=True)
                source = f"{tmp}/{table}.txt"
                con.execute(
                    f"COPY (SELECT *, '{meta['archived_at_utc']}' AS archived_at "
                    f"FROM read_csv('{source}', header=true, all_varchar=true)) "
                    f"TO '{dest}' (FORMAT parquet, COMPRESSION zstd)"
                )
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.write_text(json.dumps(meta, indent=2) + "\n")
        written += 1
        logger.info("Ingested GTFS %s", version)
    return written


def clear_lake(lake: Path) -> None:
    """Delete derived Parquet only. The raw archive is never touched."""
    if lake.exists() and not (lake / "_ingested").exists():
        raise ValueError(f"{lake} does not look like a pipeline output folder; refusing to delete")
    shutil.rmtree(lake, ignore_errors=True)
