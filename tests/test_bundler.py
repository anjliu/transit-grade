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
    """Fake metrics emitter that lets the spool test inspect upload heartbeats.

    In production, each successful bundle upload publishes a CloudWatch heartbeat.
    The collector alarm treats missing heartbeats as a stuck upload path, so a
    heartbeat must be sent only after the archive is actually stored. This class
    never talks to AWS. The spool test reads ``events`` to check that a failed
    upload records nothing, and a successful upload records one event with the
    failed-feed count from the bundle manifest.
    """

    def __init__(self) -> None:
        """Start with no recorded uploads, so a later assertion can see new heartbeats."""
        self.events: list[tuple[datetime, int, int]] = []

    def emit_bundle_uploaded(
        self,
        *,
        timestamp: datetime,
        bundle_bytes: int,
        failed_feed_fetches: int,
    ) -> None:
        """Remember one heartbeat instead of sending it to CloudWatch."""
        self.events.append((timestamp, bundle_bytes, failed_feed_fetches))


class FailingSink:
    """Fake storage sink that makes every upload fail, like an S3 outage.

    The spool test uses this to prove that a failed upload keeps the packed
    archive on disk. If the spool deleted the file after a failed upload, that
    5-minute window of collector data would be gone.
    """

    def upload_file(
        self,
        local_path: Path,
        key: str,
        content_type: str,
        metadata: dict[str, str] | None = None,
    ) -> None:
        """Fail the archive upload so the spool has to keep the local tar.gz."""
        raise RuntimeError("Simulated S3 outage")

    def upload_bytes(
        self,
        payload: bytes,
        key: str,
        content_type: str,
        metadata: dict[str, str] | None = None,
    ) -> None:
        """Fail a raw byte upload the same way a file upload fails."""
        raise RuntimeError("Simulated S3 outage")


def _sample_records() -> tuple[dict[str, bytes], list[FeedFetchRecord]]:
    """Build one poll with a saved vehicle payload and a failed trip fetch.

    The vehicle payload is the bytes the archive should contain. The failed trip
    fetch is how the test checks that the upload heartbeat reports one failed
    feed even though the collector kept running.
    """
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
    """Test window_id_for and s3_key_for_bundle.

    Expected behaviour: window_id_for floors a poll time to the start of its
    5-minute UTC window. s3_key_for_bundle turns that window id into the archive
    key under raw/agency=<agency>/date=<date>/hour=<hour>/.

    How the test works: it calls both functions with 2026-12-27 21:07:45 UTC
    and a 300-second interval, then checks that the window id is
    2026-12-27T21-05-00Z and that the S3 key uses date=2026-12-27 and hour=21.
    """
    dt = datetime(2026, 12, 27, 21, 7, 45, tzinfo=UTC)
    w_id = window_id_for(dt, 300)
    assert w_id == "2026-12-27T21-05-00Z"
    assert (
        s3_key_for_bundle("ttc", w_id)
        == "raw/agency=ttc/date=2026-12-27/hour=21/ttc_2026-12-27T21-05-00Z.tar.gz"
    )


def test_spool_packs_closed_windows_and_deletes_only_after_upload(tmp_path: Path) -> None:
    """Test BundleSpool.pack_closed_windows and BundleSpool.upload_ready_bundles.

    Expected behaviour: pack_closed_windows packs only windows that have already
    ended, and leaves the current window in pending. upload_ready_bundles
    deletes a packed archive only after the sink upload succeeds, and asks for
    a heartbeat only after that success. A failed upload keeps the packed file
    on disk and sends no heartbeat. A successful upload writes the tar.gz,
    removes the local packed file, and reports the failed-feed count from the
    bundle manifest.

    How the test works: it records two fake polls in consecutive 5-minute
    windows, then packs at the start of the later window and checks that only
    the earlier window was packed. It uploads once with FailingSink and
    RecordingMetrics, then once with LocalStorageSink. After the successful
    upload it opens the written tar.gz and checks for manifest.jsonl and the
    vehicle protobuf. The test uses a temporary folder and does not call AWS.
    """
    spool = BundleSpool(tmp_path, agency="ttc", interval_seconds=300)
    payloads, records = _sample_records()

    # One poll lands in the 21:05 window; the next lands in the still-open 21:10 window.
    spool.record_poll(datetime(2026, 12, 27, 21, 5, 10, tzinfo=UTC), payloads, records)
    spool.record_poll(datetime(2026, 12, 27, 21, 10, 5, tzinfo=UTC), payloads, records)

    # At 21:10:05 the 21:05 window is closed, so only that window should be packed.
    packed = spool.pack_closed_windows(datetime(2026, 12, 27, 21, 10, 5, tzinfo=UTC))
    assert len(packed) == 1
    assert packed[0].name == "2026-12-27T21-05-00Z.tar.gz"
    assert (spool.pending_dir / "2026-12-27T21-10-00Z").exists()
    assert not (spool.pending_dir / "2026-12-27T21-05-00Z").exists()

    # A failed upload must keep the packed file, because it is still the only copy.
    metrics = RecordingMetrics()
    uploaded = spool.upload_ready_bundles(
        FailingSink(), metrics, datetime(2026, 12, 27, 21, 10, 6, tzinfo=UTC)
    )
    assert uploaded == 0
    assert packed[0].exists()
    assert metrics.events == []

    # A successful upload may delete the local file, and only then send a heartbeat.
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
