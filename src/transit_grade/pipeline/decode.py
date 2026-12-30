"""Decode raw GTFS-RT bundles into tabular rows for one UTC hour."""

from __future__ import annotations

import json
import tarfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
from google.protobuf.message import DecodeError
from google.transit import gtfs_realtime_pb2 as gtfs_rt

TIMESTAMP = pa.timestamp("us", tz="UTC")

FEED_FETCHES = pa.schema(
    [
        ("feed", pa.string()),
        ("poll_started_at", TIMESTAMP),
        ("fetched_at", TIMESTAMP),
        ("status_code", pa.int32()),
        ("byte_length", pa.int64()),
        ("elapsed_ms", pa.int64()),
        ("payload_sha256", pa.string()),
        ("feed_timestamp", TIMESTAMP),
        ("entity_count", pa.int32()),
        ("error", pa.string()),
        ("bundle", pa.string()),
    ]
)

VEHICLE_POSITIONS = pa.schema(
    [
        ("vehicle_id", pa.string()),
        ("vehicle_timestamp", TIMESTAMP),
        ("feed_timestamp", TIMESTAMP),
        ("trip_id", pa.string()),
        ("route_id", pa.string()),
        ("trip_schedule_relationship", pa.string()),
        ("latitude", pa.float64()),
        ("longitude", pa.float64()),
        ("bearing", pa.float32()),
        ("speed_mps", pa.float32()),
        ("current_stop_sequence", pa.int32()),
        ("current_status", pa.string()),
        ("stop_id", pa.string()),
        ("occupancy_status", pa.string()),
    ]
)

STOP_PREDICTIONS = pa.schema(
    [
        ("feed", pa.string()),
        ("trip_id", pa.string()),
        ("direction_label", pa.string()),
        ("route_id", pa.string()),
        ("vehicle_id", pa.string()),
        ("trip_schedule_relationship", pa.string()),
        ("stop_sequence", pa.int32()),
        ("stop_id", pa.string()),
        ("stop_schedule_relationship", pa.string()),
        ("first_seen_at", TIMESTAMP),
        ("first_predicted_at", TIMESTAMP),
        ("last_seen_at", TIMESTAMP),
        ("last_predicted_at", TIMESTAMP),
        ("observations", pa.int32()),
    ]
)

ALERTS = pa.schema(
    [
        ("alert_id", pa.string()),
        ("cause", pa.string()),
        ("effect", pa.string()),
        ("header_text", pa.string()),
        ("description_text", pa.string()),
        ("route_ids", pa.list_(pa.string())),
        ("stop_ids", pa.list_(pa.string())),
        ("first_seen_at", TIMESTAMP),
        ("last_seen_at", TIMESTAMP),
    ]
)

SCHEMAS: dict[str, pa.Schema] = {
    "feed_fetches": FEED_FETCHES,
    "vehicle_positions": VEHICLE_POSITIONS,
    "stop_predictions": STOP_PREDICTIONS,
    "alerts": ALERTS,
}


def _ts(epoch: int) -> datetime | None:
    return datetime.fromtimestamp(epoch, tz=UTC) if epoch else None


def _enum_name(message: Any, field: str) -> str | None:
    """Return an enum's name, or its number when TTC sends a value newer than our bindings."""
    if not message.HasField(field):
        return None
    value = getattr(message, field)
    by_number = message.DESCRIPTOR.fields_by_name[field].enum_type.values_by_number
    return by_number[value].name if value in by_number else str(value)


def _english(text: Any) -> str | None:
    if not text.translation:
        return None
    for item in text.translation:
        if item.language in ("", "en"):
            return item.text
    return text.translation[0].text


class HourDecoder:
    """Accumulates decoded rows across every bundle in one UTC hour.

    Vehicle positions are de-duplicated on (vehicle_id, vehicle_timestamp). Trip updates are not
    stored prediction-by-prediction (tens of millions of rows a day): only the first and last
    prediction per trip and stop are kept. The raw bundles remain the full record.
    """

    def __init__(self) -> None:
        self._fetches: list[dict[str, Any]] = []
        self._vehicles: dict[tuple[str, int], dict[str, Any]] = {}
        self._predictions: dict[tuple[str, str, str, int, str], dict[str, Any]] = {}
        self._alerts: dict[tuple[str, str], dict[str, Any]] = {}

    def add_bundle(self, path: Path) -> None:
        with tarfile.open(path, mode="r:gz") as tar:
            manifest = tar.extractfile("manifest.jsonl")
            if manifest is None:
                raise ValueError(f"{path} has no readable manifest.jsonl")
            for line in manifest.read().decode("utf-8").splitlines():
                if not line.strip():
                    continue
                poll = json.loads(line)
                for record in poll["feeds"]:
                    payload = None
                    if record["file_relpath"]:
                        member = tar.extractfile(record["file_relpath"])
                        payload = member.read() if member else None
                    self.add_fetch(poll["poll_started_at_utc"], record, payload, path.name)

    def add_fetch(
        self, poll_started_at: str, record: dict[str, Any], payload: bytes | None, bundle: str
    ) -> None:
        feed = record["feed"]
        error = record["error"]
        message: Any = None
        if payload is not None:
            message = gtfs_rt.FeedMessage()
            try:
                message.ParseFromString(payload)
            except DecodeError as exc:
                error, message = f"DecodeError: {exc}", None

        fetched_at = datetime.fromisoformat(record["fetched_at_utc"])
        self._fetches.append(
            {
                "feed": feed,
                "poll_started_at": datetime.fromisoformat(poll_started_at),
                "fetched_at": fetched_at,
                "status_code": record["status_code"],
                "byte_length": record["byte_length"],
                "elapsed_ms": record["elapsed_ms"],
                "payload_sha256": record["sha256"],
                "feed_timestamp": _ts(message.header.timestamp) if message else None,
                "entity_count": len(message.entity) if message else None,
                "error": error,
                "bundle": bundle,
            }
        )
        if message is None:
            return
        seen_at = _ts(message.header.timestamp) or fetched_at
        if feed == "vehicles":
            self._add_vehicles(message, seen_at)
        elif feed in ("trips", "subway_trips"):
            self._add_trip_updates(feed, message, seen_at)
        elif feed == "alerts":
            self._add_alerts(message, seen_at)

    def _add_vehicles(self, message: Any, seen_at: datetime) -> None:
        for entity in message.entity:
            if not entity.HasField("vehicle"):
                continue
            v = entity.vehicle
            key = (v.vehicle.id, v.timestamp)
            if key in self._vehicles:
                continue
            has_sequence = v.HasField("current_stop_sequence")
            self._vehicles[key] = {
                "vehicle_id": v.vehicle.id,
                "vehicle_timestamp": _ts(v.timestamp),
                "feed_timestamp": seen_at,
                "trip_id": v.trip.trip_id or None,
                "route_id": v.trip.route_id or None,
                "trip_schedule_relationship": _enum_name(v.trip, "schedule_relationship"),
                "latitude": v.position.latitude,
                "longitude": v.position.longitude,
                "bearing": v.position.bearing if v.position.HasField("bearing") else None,
                "speed_mps": v.position.speed if v.position.HasField("speed") else None,
                "current_stop_sequence": v.current_stop_sequence if has_sequence else None,
                "current_status": _enum_name(v, "current_status"),
                "stop_id": v.stop_id or None,
                "occupancy_status": _enum_name(v, "occupancy_status"),
            }

    def _add_trip_updates(self, feed: str, message: Any, seen_at: datetime) -> None:
        for entity in message.entity:
            if not entity.HasField("trip_update"):
                continue
            update = entity.trip_update
            # Subway entity ids look like "subway-194406349|South"; one trip can appear twice.
            label = entity.id.partition("|")[2] if feed == "subway_trips" else ""
            trip_relationship = _enum_name(update.trip, "schedule_relationship")
            for stop in update.stop_time_update:
                epoch = stop.arrival.time or stop.departure.time
                predicted_at = _ts(epoch)
                key = (feed, update.trip.trip_id, label, stop.stop_sequence, stop.stop_id)
                row = self._predictions.get(key)
                if row is None:
                    row = self._predictions[key] = {
                        "feed": feed,
                        "trip_id": update.trip.trip_id,
                        "direction_label": label or None,
                        "stop_sequence": stop.stop_sequence,
                        "stop_id": stop.stop_id or None,
                        "first_seen_at": seen_at,
                        "first_predicted_at": predicted_at,
                        "last_seen_at": seen_at,
                        "observations": 0,
                    }
                elif seen_at < row["last_seen_at"]:
                    continue
                row["route_id"] = update.trip.route_id or None
                row["vehicle_id"] = update.vehicle.id or None
                row["trip_schedule_relationship"] = trip_relationship
                row["stop_schedule_relationship"] = _enum_name(stop, "schedule_relationship")
                row["last_seen_at"] = seen_at
                row["last_predicted_at"] = predicted_at
                row["observations"] += 1

    def _add_alerts(self, message: Any, seen_at: datetime) -> None:
        for entity in message.entity:
            if not entity.HasField("alert"):
                continue
            alert = entity.alert
            description = _english(alert.description_text)
            key = (entity.id, description or "")
            if key in self._alerts:
                self._alerts[key]["last_seen_at"] = max(
                    self._alerts[key]["last_seen_at"], seen_at
                )
                continue
            informed = alert.informed_entity
            self._alerts[key] = {
                "alert_id": entity.id,
                "cause": _enum_name(alert, "cause"),
                "effect": _enum_name(alert, "effect"),
                "header_text": _english(alert.header_text),
                "description_text": description,
                "route_ids": sorted({e.route_id for e in informed if e.route_id}),
                "stop_ids": sorted({e.stop_id for e in informed if e.stop_id}),
                "first_seen_at": seen_at,
                "last_seen_at": seen_at,
            }

    def tables(self) -> dict[str, pa.Table]:
        rows = {
            "feed_fetches": self._fetches,
            "vehicle_positions": sorted(
                self._vehicles.values(), key=lambda r: (r["route_id"] or "", r["vehicle_id"])
            ),
            "stop_predictions": sorted(
                self._predictions.values(), key=lambda r: (r["route_id"] or "", r["trip_id"])
            ),
            "alerts": list(self._alerts.values()),
        }
        return {
            name: pa.Table.from_pylist(values, schema=SCHEMAS[name])
            for name, values in rows.items()
        }
