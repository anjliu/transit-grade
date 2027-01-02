from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from google.transit import gtfs_realtime_pb2 as gtfs_rt

from transit_grade.bundler import BundleSpool, FeedFetchRecord
from transit_grade.metrics import NoopMetricsEmitter
from transit_grade.pipeline.cli import (
    DEFAULT_ARCHIVE,
    DEFAULT_DATABASE,
    DEFAULT_LAKE,
    build,
    main,
    needs_full_refresh,
    resolve_pipeline_paths,
)
from transit_grade.pipeline.decode import HourDecoder
from transit_grade.pipeline.ingest import clear_lake, ingest_realtime
from transit_grade.storage import LocalStorageSink

T0 = int(datetime(2026, 12, 28, 17, 0, tzinfo=UTC).timestamp())


def _message(ts: int) -> gtfs_rt.FeedMessage:
    """Build an empty GTFS-Realtime message with the given header timestamp."""
    message = gtfs_rt.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    message.header.timestamp = ts
    return message


def _vehicles(ts: int, vehicle_ts: int) -> bytes:
    """Serialize one vehicle report with separate feed and vehicle timestamps."""
    message = _message(ts)
    entity = message.entity.add(id="1")
    entity.vehicle.vehicle.id = "4401"
    entity.vehicle.timestamp = vehicle_ts
    entity.vehicle.position.latitude = 43.65
    entity.vehicle.position.longitude = -79.39
    return message.SerializeToString()


def _trips(ts: int, arrival: int) -> bytes:
    """Serialize one trip update for route 510 with a predicted arrival time."""
    message = _message(ts)
    entity = message.entity.add(id="1")
    entity.trip_update.trip.trip_id = "100"
    entity.trip_update.trip.route_id = "510"
    stop = entity.trip_update.stop_time_update.add(stop_sequence=3, stop_id="620")
    stop.arrival.time = arrival
    return message.SerializeToString()


def _record(feed: str, payload: bytes | None, error: str | None = None) -> FeedFetchRecord:
    """Build a manifest record for a successful fetch, or a failed fetch when payload is missing."""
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
    """Feed one fake fetch into the decoder, including failed fetches with no payload."""
    record = _record(feed, payload, error).__dict__
    decoder.add_fetch("2026-12-28T17:00:05+00:00", record, payload, "b.tar.gz")


def test_repeated_vehicle_reports_are_stored_once() -> None:
    """Test HourDecoder.add_fetch and HourDecoder.tables for vehicle positions.

    Expected behaviour: vehicle reports are de-duplicated on
    (vehicle_id, vehicle_timestamp). Two polls that return the same vehicle
    timestamp keep one row. A later report with a new vehicle timestamp is
    stored as a second row. Missing trip and stop fields stay empty.

    How the test works: it feeds three fake vehicle payloads into one decoder.
    The first two share vehicle timestamp T0-10; the third uses T0+50. It then
    reads vehicle_positions and checks the stored timestamps and that trip_id
    and current_stop_sequence are None on the first row.
    """
    decoder = HourDecoder()
    _add(decoder, "vehicles", _vehicles(T0, T0 - 10))
    _add(decoder, "vehicles", _vehicles(T0 + 30, T0 - 10))
    _add(decoder, "vehicles", _vehicles(T0 + 60, T0 + 50))

    rows = decoder.tables()["vehicle_positions"].to_pylist()
    assert [int(r["vehicle_timestamp"].timestamp()) - T0 for r in rows] == [-10, 50]
    assert rows[0]["trip_id"] is None
    assert rows[0]["current_stop_sequence"] is None


def test_trip_updates_are_recorded_as_fetches_only() -> None:
    """Test HourDecoder.add_fetch and HourDecoder.tables for trip updates.

    Expected behaviour: a trip-update poll is stored in feed_fetches with its
    entity count. The decoder writes no prediction table.

    How the test works: it feeds one fake trips payload with a single stop
    prediction, then checks the fetch row and that tables() has no
    stop_predictions entry.
    """
    decoder = HourDecoder()
    _add(decoder, "trips", _trips(T0, T0 + 300))

    tables = decoder.tables()
    (fetch,) = tables["feed_fetches"].to_pylist()
    assert fetch["feed"] == "trips"
    assert fetch["entity_count"] == 1
    assert fetch["error"] is None
    assert "stop_predictions" not in tables


def test_failed_empty_and_corrupt_fetches_are_recorded_without_rows() -> None:
    """Test HourDecoder.add_fetch and HourDecoder.tables for failed fetches.

    Expected behaviour: every fetch is recorded in feed_fetches. A missing
    payload keeps the HTTP error. A valid empty feed has entity_count 0 and no
    error. Undecodable bytes become a DecodeError. None of these fetches create
    vehicle rows.

    How the test works: it feeds a failed vehicle fetch with no payload, a
    header-only subway_trips message, and corrupt trip bytes. It then checks
    the three feed_fetches rows and that vehicle_positions is empty.
    """
    decoder = HourDecoder()
    _add(decoder, "vehicles", None, "HTTP 503")
    _add(decoder, "subway_trips", _message(T0).SerializeToString())
    _add(decoder, "trips", b"\xff\xff\xff")

    tables = decoder.tables()
    failed, empty, corrupt = tables["feed_fetches"].to_pylist()
    assert failed["error"] == "HTTP 503" and failed["entity_count"] is None
    assert empty["error"] is None and empty["entity_count"] == 0
    assert corrupt["error"].startswith("DecodeError")
    assert tables["vehicle_positions"].num_rows == 0
    assert "stop_predictions" not in tables


def test_ingest_reads_collector_bundles_and_skips_unchanged_hours(tmp_path: Path) -> None:
    """Test ingest_realtime.

    Expected behaviour: ingest_realtime decodes collector bundles into lake
    Parquet and returns the written hour partitions. A later run with the same
    inputs skips that hour and returns an empty list.

    How the test works: it builds one collector bundle with a single vehicle
    payload, uploads it to a local archive, and calls ingest_realtime. It
    checks that the written partition is that hour and that the vehicle
    Parquet file has one row. It then calls ingest_realtime again and checks
    that the return value is empty.
    """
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

    assert ingest_realtime(archive, lake, workers=1) == ["date=2026-12-28/hour=17"]
    part = lake / "vehicle_positions/date=2026-12-28/hour=17/part.parquet"
    assert pq.read_metadata(part).num_rows == 1
    assert ingest_realtime(archive, lake, workers=1) == []


def test_clear_lake_refuses_unrelated_folder(tmp_path: Path) -> None:
    """Test clear_lake.

    Expected behaviour: clear_lake deletes a pipeline lake, and refuses to
    delete a folder that does not contain the ingest marker. A refused delete
    leaves the folder's files in place.

    How the test works: it creates a temporary folder with keep.txt and no
    _ingested marker, calls clear_lake, and checks that ValueError is raised
    and keep.txt still exists.
    """
    (tmp_path / "keep.txt").write_text("raw")
    with pytest.raises(ValueError, match="refusing"):
        clear_lake(tmp_path)
    assert (tmp_path / "keep.txt").exists()


def test_full_refresh_only_when_rebuilding_the_lake() -> None:
    """Test needs_full_refresh.

    Expected behaviour: newly ingested or rewritten hours stay incremental,
    including older rewritten hours and new GTFS versions. Only rebuild=True
    forces a full refresh.

    How the test works: it calls needs_full_refresh with recent hours, an old
    rewritten hour, a GTFS write, and rebuild=True.
    """
    assert not needs_full_refresh(["date=2026-12-31/hour=17"])
    assert not needs_full_refresh(["date=2026-12-28/hour=17"])
    assert not needs_full_refresh([], gtfs_written=1)
    assert needs_full_refresh([], rebuild=True)


def test_dev_paths_keep_the_existing_local_defaults() -> None:
    """Test resolve_pipeline_paths for the default dev target.

    Expected behaviour: omitting archive, lake, and database keeps the current
    local defaults. The target is dev. dbt artifacts stay next to the database.

    How the test works: it resolves a dev run with every optional path unset
    and checks the archive, lake, database, and dbt artifact paths.
    """
    paths = resolve_pipeline_paths(
        command="run",
        target="dev",
        archive=None,
        lake=None,
        database=None,
        environ={},
    )
    assert paths.target == "dev"
    assert paths.archive == DEFAULT_ARCHIVE
    assert paths.lake == DEFAULT_LAKE
    assert paths.database == DEFAULT_DATABASE
    assert paths.dbt_target_path == DEFAULT_DATABASE.parent / "dbt" / "target"
    assert paths.dbt_log_path == DEFAULT_DATABASE.parent / "dbt" / "logs"


def test_prod_paths_are_derived_from_the_absolute_root(tmp_path: Path) -> None:
    """Test resolve_pipeline_paths for an explicit prod target.

    Expected behaviour: production lake, database, and dbt artifacts are
    derived from TRANSIT_GRADE_PROD_ROOT. Production ingest requires an
    explicit absolute archive.

    How the test works: it points the prod root and archive at temporary
    folders and checks the derived paths.
    """
    root = tmp_path / "prod-root"
    archive = tmp_path / "archive"
    root.mkdir()
    archive.mkdir()
    paths = resolve_pipeline_paths(
        command="run",
        target="prod",
        archive=archive,
        lake=None,
        database=None,
        environ={"TRANSIT_GRADE_PROD_ROOT": str(root)},
    )
    assert paths.target == "prod"
    assert paths.archive == archive
    assert paths.lake == root / "lake"
    assert paths.database == root / "transit_grade.duckdb"
    assert paths.dbt_target_path == root / "dbt" / "target"
    assert paths.dbt_log_path == root / "dbt" / "logs"


def test_prod_rejects_missing_or_conflicting_configuration(tmp_path: Path) -> None:
    """Test resolve_pipeline_paths for incomplete or conflicting prod settings.

    Expected behaviour: missing root, a relative root, a missing archive, a
    relative archive, and lake, database, or environment paths that disagree
    with the derived production locations all raise ValueError.

    How the test works: it calls resolve_pipeline_paths with each invalid
    combination and checks the error text.
    """
    root = tmp_path / "prod-root"
    archive = tmp_path / "archive"
    with pytest.raises(ValueError, match="TRANSIT_GRADE_PROD_ROOT is required"):
        resolve_pipeline_paths(
            command="run",
            target="prod",
            archive=archive,
            lake=None,
            database=None,
            environ={},
        )
    with pytest.raises(ValueError, match="must be an absolute path"):
        resolve_pipeline_paths(
            command="build",
            target="prod",
            archive=None,
            lake=None,
            database=None,
            environ={"TRANSIT_GRADE_PROD_ROOT": "relative-prod"},
        )
    with pytest.raises(ValueError, match="--archive is required"):
        resolve_pipeline_paths(
            command="ingest",
            target="prod",
            archive=None,
            lake=None,
            database=None,
            environ={"TRANSIT_GRADE_PROD_ROOT": str(root)},
        )
    with pytest.raises(ValueError, match="--archive must be an absolute path"):
        resolve_pipeline_paths(
            command="run",
            target="prod",
            archive=Path("relative-archive"),
            lake=None,
            database=None,
            environ={"TRANSIT_GRADE_PROD_ROOT": str(root)},
        )
    with pytest.raises(ValueError, match="--lake conflicts"):
        resolve_pipeline_paths(
            command="build",
            target="prod",
            archive=None,
            lake=tmp_path / "other-lake",
            database=None,
            environ={"TRANSIT_GRADE_PROD_ROOT": str(root)},
        )
    with pytest.raises(ValueError, match="TRANSIT_GRADE_DB conflicts"):
        resolve_pipeline_paths(
            command="build",
            target="prod",
            archive=None,
            lake=None,
            database=None,
            environ={
                "TRANSIT_GRADE_PROD_ROOT": str(root),
                "TRANSIT_GRADE_DB": str(tmp_path / "other.duckdb"),
            },
        )


def test_prod_missing_root_fails_before_writing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test transit-grade-pipeline run --target prod with no production root.

    Expected behaviour: the command exits before ingest or rebuild, and the
    working directory stays empty.

    How the test works: it runs main in a temporary directory without
    TRANSIT_GRADE_PROD_ROOT and checks that SystemExit is raised and no files
    appear.
    """
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("TRANSIT_GRADE_PROD_ROOT", raising=False)
    archive = str(tmp_path / "archive")
    monkeypatch.setattr(
        "sys.argv",
        ["transit-grade-pipeline", "run", "--target", "prod", "--archive", archive],
    )
    with pytest.raises(SystemExit, match="2"):
        main()
    assert list(tmp_path.iterdir()) == []


def test_build_passes_the_selected_target_to_dbt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test build.

    Expected behaviour: build forwards --target to dbt and uses the supplied
    artifact directories.

    How the test works: it replaces subprocess.run with a recorder, calls
    build for prod, and checks the dbt command and environment.
    """
    recorded: dict[str, object] = {}

    def fake_run(command: list[str], env: dict[str, str], check: bool) -> object:
        recorded["command"] = command
        recorded["env"] = env
        recorded["check"] = check
        return type("Result", (), {"returncode": 0})()

    monkeypatch.setattr("transit_grade.pipeline.cli.subprocess.run", fake_run)
    root = tmp_path / "prod-root"
    lake = root / "lake"
    database = root / "transit_grade.duckdb"
    assert (
        build(
            lake,
            database,
            target="prod",
            dbt_target_path=root / "dbt" / "target",
            dbt_log_path=root / "dbt" / "logs",
            prod_root=root,
        )
        == 0
    )
    command = recorded["command"]
    assert isinstance(command, list)
    assert "--target" in command
    assert command[command.index("--target") + 1] == "prod"
    assert "--vars" in command
    env = recorded["env"]
    assert isinstance(env, dict)
    assert env["TRANSIT_GRADE_PROD_ROOT"] == str(root.resolve())
    assert env["DBT_TARGET_PATH"] == str(root / "dbt" / "target")
