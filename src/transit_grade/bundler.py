"""Disk-backed 5-minute spool and tar.gz bundler for GTFS-RT snapshots."""

from __future__ import annotations

import hashlib
import json
import logging
import shutil
import tarfile
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path

from transit_grade.metrics import MetricsEmitter
from transit_grade.storage import StorageSink

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class FeedFetchRecord:
    feed: str
    url: str
    fetched_at_utc: str
    status_code: int | None
    byte_length: int
    sha256: str | None
    elapsed_ms: int
    etag: str | None
    last_modified: str | None
    http_date: str | None
    content_type: str | None
    file_relpath: str | None
    error: str | None


@dataclass(frozen=True)
class PollManifestEntry:
    poll_started_at_utc: str
    window_id: str
    feeds: list[FeedFetchRecord]


def window_id_for(dt: datetime, interval_seconds: int = 300) -> str:
    """Return the UTC window identifier floored to interval_seconds."""
    utc_dt = dt.astimezone(UTC)
    epoch = int(utc_dt.timestamp())
    floored = epoch - (epoch % interval_seconds)
    w_dt = datetime.fromtimestamp(floored, tz=UTC)
    return w_dt.strftime("%Y-%m-%dT%H-%M-%SZ")


def s3_key_for_bundle(agency: str, window_id: str) -> str:
    """Build Hive-partitioned S3 key: raw/agency=ttc/date=YYYY-MM-DD/hour=HH/ttc_<window>.tar.gz."""
    # window_id format: YYYY-MM-DDTHH-MM-SSZ
    date_part = window_id[:10]
    hour_part = window_id[11:13]
    return f"raw/agency={agency}/date={date_part}/hour={hour_part}/{agency}_{window_id}.tar.gz"


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(65536):
            digest.update(chunk)
    return digest.hexdigest()


class BundleSpool:
    """Spools raw polls to local EBS and uploads closed 5-minute tar.gz bundles."""

    def __init__(self, data_dir: Path, agency: str, interval_seconds: int = 300) -> None:
        self._agency = agency
        self._interval_seconds = interval_seconds
        self._pending_dir = data_dir / "spool" / "pending"
        self._ready_dir = data_dir / "spool" / "ready"
        self._pending_dir.mkdir(parents=True, exist_ok=True)
        self._ready_dir.mkdir(parents=True, exist_ok=True)

    @property
    def pending_dir(self) -> Path:
        return self._pending_dir

    @property
    def ready_dir(self) -> Path:
        return self._ready_dir

    def record_poll(
        self,
        poll_time: datetime,
        feed_payloads: dict[str, bytes],
        records: list[FeedFetchRecord],
    ) -> str:
        """Persist one poll's raw payloads and manifest line to disk."""
        w_id = window_id_for(poll_time, self._interval_seconds)
        w_dir = self._pending_dir / w_id
        poll_stamp = poll_time.astimezone(UTC).strftime("%Y%m%dT%H%M%S_%fZ")
        poll_dir = w_dir / "polls" / poll_stamp
        poll_dir.mkdir(parents=True, exist_ok=True)

        updated_records: list[FeedFetchRecord] = []
        for rec in records:
            payload = feed_payloads.get(rec.feed)
            relpath: str | None = None
            if payload is not None:
                filename = f"{rec.feed}.pb"
                target = poll_dir / filename
                tmp = target.with_suffix(".pb.tmp")
                tmp.write_bytes(payload)
                tmp.replace(target)
                relpath = f"polls/{poll_stamp}/{filename}"
            updated_records.append(
                FeedFetchRecord(
                    feed=rec.feed,
                    url=rec.url,
                    fetched_at_utc=rec.fetched_at_utc,
                    status_code=rec.status_code,
                    byte_length=rec.byte_length,
                    sha256=rec.sha256,
                    elapsed_ms=rec.elapsed_ms,
                    etag=rec.etag,
                    last_modified=rec.last_modified,
                    http_date=rec.http_date,
                    content_type=rec.content_type,
                    file_relpath=relpath,
                    error=rec.error,
                )
            )

        entry = PollManifestEntry(
            poll_started_at_utc=poll_time.astimezone(UTC).isoformat(),
            window_id=w_id,
            feeds=updated_records,
        )
        manifest_path = w_dir / "manifest.jsonl"
        with manifest_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(asdict(entry), separators=(",", ":")) + "\n")
            fh.flush()
        return w_id

    def pack_closed_windows(self, now: datetime, *, include_current: bool = False) -> list[Path]:
        """Tar+gzip every pending window older than the current window (or all if shutting down)."""
        current_w_id = window_id_for(now, self._interval_seconds)
        packed: list[Path] = []
        for w_dir in sorted(self._pending_dir.iterdir()):
            if not w_dir.is_dir():
                continue
            w_id = w_dir.name
            if not include_current and w_id >= current_w_id:
                continue
            archive_path = self._ready_dir / f"{w_id}.tar.gz"
            tmp_path = self._ready_dir / f"{w_id}.tar.gz.tmp"
            if archive_path.exists():
                # Avoid overwriting an unuploaded bundle from a previous run.
                suffix = now.astimezone(UTC).strftime("%H%M%S")
                archive_path = self._ready_dir / f"{w_id}_r{suffix}.tar.gz"
                tmp_path = archive_path.with_suffix(".gz.tmp")

            with tarfile.open(tmp_path, mode="w:gz", compresslevel=6) as tar:
                for item in sorted(w_dir.rglob("*")):
                    if item.is_file():
                        tar.add(item, arcname=item.relative_to(w_dir).as_posix())
            tmp_path.replace(archive_path)
            shutil.rmtree(w_dir)
            packed.append(archive_path)
            logger.info(
                "Packed bundle %s (%d bytes)", archive_path.name, archive_path.stat().st_size
            )
        return packed

    def upload_ready_bundles(
        self,
        sink: StorageSink,
        metrics: MetricsEmitter,
        now: datetime,
    ) -> int:
        """Upload every ready tar.gz bundle; delete locally ONLY after sink confirms receipt."""
        uploaded = 0
        for archive_path in sorted(self._ready_dir.glob("*.tar.gz")):
            stem = archive_path.name.removesuffix(".tar.gz")
            # Strip any recovery suffix when computing the partition window id
            base_window_id = stem.split("_r", 1)[0]
            key = s3_key_for_bundle(self._agency, base_window_id)
            if stem != base_window_id:
                date_part = base_window_id[:10]
                hour_part = base_window_id[11:13]
                key = (
                    f"raw/agency={self._agency}/date={date_part}/hour={hour_part}/"
                    f"{self._agency}_{stem}.tar.gz"
                )

            digest = sha256_file(archive_path)
            size = archive_path.stat().st_size
            failed_fetches = _count_failed_fetches(archive_path)
            try:
                sink.upload_file(
                    local_path=archive_path,
                    key=key,
                    content_type="application/gzip",
                    metadata={"sha256": digest, "window_id": base_window_id},
                )
            except Exception:
                logger.exception(
                    "Failed uploading %s to %s; keeping on disk for retry", archive_path, key
                )
                continue

            # Only remove local archive once S3/sink upload succeeded without error.
            archive_path.unlink()
            uploaded += 1
            logger.info(
                "Uploaded %s (%d bytes, sha256=%s) and removed local copy",
                key,
                size,
                digest[:12],
            )
            metrics.emit_bundle_uploaded(
                timestamp=now.astimezone(UTC),
                bundle_bytes=size,
                failed_feed_fetches=failed_fetches,
            )
        return uploaded


def _count_failed_fetches(archive_path: Path) -> int:
    """Count failed feed fetches recorded in the bundle's manifest.jsonl."""
    failures = 0
    try:
        with tarfile.open(archive_path, mode="r:gz") as tar:
            try:
                member = tar.getmember("manifest.jsonl")
            except KeyError:
                return 0
            fh = tar.extractfile(member)
            if fh is None:
                return 0
            for raw_line in fh:
                entry = json.loads(raw_line.decode("utf-8"))
                for rec in entry.get("feeds", []):
                    if rec.get("error") is not None or rec.get("status_code") != 200:
                        failures += 1
    except Exception:
        logger.debug(
            "Could not inspect manifest in %s for error count", archive_path, exc_info=True
        )
    return failures
