from __future__ import annotations

import json
import tarfile
from datetime import UTC, datetime
from pathlib import Path

from transit_grade.bundler import (
    BundleSpool,
    FeedFetchRecord,
    s3_key_for_bundle,
    window_id_for,
)
from transit_grade.storage import LocalStorageSink


class RecordingMetrics:
    def __init__(self) -> None:
        self.events: list[tuple[datetime, int, int]] = []

    def emit_bundle_uploaded(
        self,
        *,
        timestamp: datetime,
        bundle_bytes: int,
        failed_feed_fetches: int,
    ) -> None:
        self.events.append((timestamp, bundle_bytes, failed_feed_fetches))


class FailingSink:
    def upload_file(
        self,
        local_path: Path,
        key: str,
        content_type: str,
        metadata: dict[str, str] | None = None,
    ) -> None:
        raise RuntimeError("Simulated S3 outage")

    def upload_bytes(
        self,
        payload: bytes,
        key: str,
        content_type: str,
        metadata: dict[str, str] | None = None,
    ) -> None:
        raise RuntimeError("Simulated S3 outage")


def _sample_records() -> tuple[dict[str, bytes], list[FeedFetchRecord]]:
    payloads = {"vehicles": b"\x0a\x02ok"}
    records = [
        FeedFetchRecord(
            feed="vehicles",
            url="https://bustime.ttc.ca/gtfsrt/vehicles",
            fetched_at_utc="2026-12-27T21:05:10+00:00",
            status_code=200,
            byte_length=4,
            sha256="abc",
            elapsed_ms=42,
            etag=None,
            last_modified=None,
            http_date=None,
            content_type="application/x-google-protobuf",
            file_relpath=None,
            error=None,
        ),
        FeedFetchRecord(
            feed="trips",
            url="https://bustime.ttc.ca/gtfsrt/trips",
            fetched_at_utc="2026-12-27T21:05:10+00:00",
            status_code=503,
            byte_length=0,
            sha256=None,
            elapsed_ms=100,
            etag=None,
            last_modified=None,
            http_date=None,
            content_type=None,
            file_relpath=None,
            error="HTTP 503",
        ),
    ]
    return payloads, records


def test_window_id_and_s3_key() -> None:
    dt = datetime(2026, 12, 27, 21, 7, 45, tzinfo=UTC)
    w_id = window_id_for(dt, 300)
    assert w_id == "2026-12-27T21-05-00Z"
    assert (
        s3_key_for_bundle("ttc", w_id)
        == "raw/agency=ttc/date=2026-12-27/hour=21/ttc_2026-12-27T21-05-00Z.tar.gz"
    )


def test_spool_packs_closed_windows_and_deletes_only_after_upload(tmp_path: Path) -> None:
    spool = BundleSpool(tmp_path, agency="ttc", interval_seconds=300)
    payloads, records = _sample_records()

    # Poll in 21:05 window and another in 21:10 window
    spool.record_poll(datetime(2026, 12, 27, 21, 5, 10, tzinfo=UTC), payloads, records)
    spool.record_poll(datetime(2026, 12, 27, 21, 10, 5, tzinfo=UTC), payloads, records)

    # At 21:10:05, only the 21:05 window is closed; 21:10 stays pending.
    packed = spool.pack_closed_windows(datetime(2026, 12, 27, 21, 10, 5, tzinfo=UTC))
    assert len(packed) == 1
    assert packed[0].name == "2026-12-27T21-05-00Z.tar.gz"
    assert (spool.pending_dir / "2026-12-27T21-10-00Z").exists()
    assert not (spool.pending_dir / "2026-12-27T21-05-00Z").exists()

    # Failed upload MUST preserve the local archive on disk.
    metrics = RecordingMetrics()
    uploaded = spool.upload_ready_bundles(
        FailingSink(), metrics, datetime(2026, 12, 27, 21, 10, 6, tzinfo=UTC)
    )
    assert uploaded == 0
    assert packed[0].exists()
    assert metrics.events == []

    # Successful upload removes local archive and emits heartbeat metric.
    local_sink = LocalStorageSink(tmp_path / "archive")
    uploaded = spool.upload_ready_bundles(
        local_sink, metrics, datetime(2026, 12, 27, 21, 10, 7, tzinfo=UTC)
    )
    assert uploaded == 1
    assert not packed[0].exists()
    assert len(metrics.events) == 1
    _, bundle_bytes, failed_count = metrics.events[0]
    assert bundle_bytes > 0
    assert failed_count == 1

    dest = (
        tmp_path
        / "archive"
        / "raw/agency=ttc/date=2026-12-27/hour=21/ttc_2026-12-27T21-05-00Z.tar.gz"
    )
    assert dest.exists()
    with tarfile.open(dest, mode="r:gz") as tar:
        names = tar.getnames()
        assert "manifest.jsonl" in names
        assert any(name.endswith("vehicles.pb") for name in names)
        manifest_fh = tar.extractfile("manifest.jsonl")
        assert manifest_fh is not None
        row = json.loads(manifest_fh.read().decode("utf-8").strip())
        assert row["window_id"] == "2026-12-27T21-05-00Z"
        assert len(row["feeds"]) == 2
