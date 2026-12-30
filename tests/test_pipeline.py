from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from google.transit import gtfs_realtime_pb2 as gtfs_rt

from transit_grade.bundler import BundleSpool, FeedFetchRecord
from transit_grade.metrics import NoopMetricsEmitter
from transit_grade.pipeline.decode import HourDecoder
from transit_grade.pipeline.ingest import clear_lake, ingest_realtime
from transit_grade.storage import LocalStorageSink

T0 = int(datetime(2026, 12, 28, 17, 0, tzinfo=UTC).timestamp())


def _message(ts: int) -> gtfs_rt.FeedMessage:
    message = gtfs_rt.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    message.header.timestamp = ts
    return message


def _vehicles(ts: int, vehicle_ts: int) -> bytes:
    message = _message(ts)
    entity = message.entity.add(id="1")
    entity.vehicle.vehicle.id = "4401"
    entity.vehicle.timestamp = vehicle_ts
    entity.vehicle.position.latitude = 43.65
    entity.vehicle.position.longitude = -79.39
    return message.SerializeToString()


def _trips(ts: int, arrival: int) -> bytes:
    message = _message(ts)
    entity = message.entity.add(id="1")
    entity.trip_update.trip.trip_id = "100"
    entity.trip_update.trip.route_id = "510"
    stop = entity.trip_update.stop_time_update.add(stop_sequence=3, stop_id="620")
    stop.arrival.time = arrival
    return message.SerializeToString()


def _record(feed: str, payload: bytes | None, error: str | None = None) -> FeedFetchRecord:
    return FeedFetchRecord(
        feed=feed,
        url=f"https://example.test/{feed}",
        fetched_at_utc="2026-12-28T17:00:05+00:00",
        status_code=200 if payload is not None else 503,
        byte_length=len(payload or b""),
        sha256=None,
        elapsed_ms=10,
        etag=None,
        last_modified=None,
        http_date=None,
        content_type=None,
        file_relpath=None,
        error=error,
    )


def _add(decoder: HourDecoder, feed: str, payload: bytes | None, error: str | None = None) -> None:
    record = _record(feed, payload, error).__dict__
    decoder.add_fetch("2026-12-28T17:00:05+00:00", record, payload, "b.tar.gz")


def test_repeated_vehicle_reports_are_stored_once() -> None:
    decoder = HourDecoder()
    _add(decoder, "vehicles", _vehicles(T0, T0 - 10))
    _add(decoder, "vehicles", _vehicles(T0 + 30, T0 - 10))
    _add(decoder, "vehicles", _vehicles(T0 + 60, T0 + 50))

    rows = decoder.tables()["vehicle_positions"].to_pylist()
    assert [int(r["vehicle_timestamp"].timestamp()) - T0 for r in rows] == [-10, 50]
    assert rows[0]["trip_id"] is None
    assert rows[0]["current_stop_sequence"] is None


def test_trip_updates_keep_first_and_last_prediction() -> None:
    decoder = HourDecoder()
    for offset, arrival in ((0, 300), (30, 340), (60, 320)):
        _add(decoder, "trips", _trips(T0 + offset, T0 + arrival))

    (row,) = decoder.tables()["stop_predictions"].to_pylist()
    assert int(row["first_predicted_at"].timestamp()) - T0 == 300
    assert int(row["last_predicted_at"].timestamp()) - T0 == 320
    assert int(row["last_seen_at"].timestamp()) - T0 == 60
    assert row["observations"] == 3


def test_failed_empty_and_corrupt_fetches_are_recorded_without_rows() -> None:
    decoder = HourDecoder()
    _add(decoder, "vehicles", None, "HTTP 503")
    _add(decoder, "subway_trips", _message(T0).SerializeToString())
    _add(decoder, "trips", b"\xff\xff\xff")

    tables = decoder.tables()
    failed, empty, corrupt = tables["feed_fetches"].to_pylist()
    assert failed["error"] == "HTTP 503" and failed["entity_count"] is None
    assert empty["error"] is None and empty["entity_count"] == 0
    assert corrupt["error"].startswith("DecodeError")
    assert tables["vehicle_positions"].num_rows == tables["stop_predictions"].num_rows == 0


def test_ingest_reads_collector_bundles_and_skips_unchanged_hours(tmp_path: Path) -> None:
    payload = _vehicles(T0, T0 - 10)
    spool = BundleSpool(tmp_path / "spool", agency="ttc", interval_seconds=300)
    spool.record_poll(
        datetime(2026, 12, 28, 17, 0, 5, tzinfo=UTC),
        {"vehicles": payload},
        [_record("vehicles", payload)],
    )
    later = datetime(2026, 12, 28, 17, 5, 0, tzinfo=UTC)
    spool.pack_closed_windows(later)
    archive, lake = tmp_path / "archive", tmp_path / "lake"
    spool.upload_ready_bundles(LocalStorageSink(archive), NoopMetricsEmitter(), later)

    assert ingest_realtime(archive, lake, workers=1) == 1
    part = lake / "vehicle_positions/date=2026-12-28/hour=17/part.parquet"
    assert pq.read_metadata(part).num_rows == 1
    assert ingest_realtime(archive, lake, workers=1) == 0


def test_clear_lake_refuses_unrelated_folder(tmp_path: Path) -> None:
    (tmp_path / "keep.txt").write_text("raw")
    with pytest.raises(ValueError, match="refusing"):
        clear_lake(tmp_path)
    assert (tmp_path / "keep.txt").exists()
