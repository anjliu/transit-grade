from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import httpx

from transit_grade.bundler import BundleSpool
from transit_grade.collector import poll_once
from transit_grade.feeds import RealtimeFeed


def test_poll_once_records_success_and_failure(tmp_path: Path) -> None:
    """Test poll_once.

    Expected behaviour: poll_once fetches every configured feed for one poll,
    writes successful payloads to the spool, and records every fetch in the
    poll manifest, including HTTP errors and network failures. Failed feeds
    do not produce a saved protobuf file.

    How the test works: a fake HTTP transport returns vehicle bytes, a 502 for
    trips, and a connection error for alerts. The test calls poll_once with
    those three feeds, then checks the window id, the manifest lines, and that
    the only saved protobuf is vehicles.pb.
    """

    def handler(request: httpx.Request) -> httpx.Response:
        """Return a vehicle payload, a trip-feed error, or a connection failure."""
        if request.url.path.endswith("/vehicles"):
            return httpx.Response(
                200,
                content=b"fake-protobuf-bytes",
                headers={"content-type": "application/x-google-protobuf"},
            )
        if request.url.path.endswith("/trips"):
            return httpx.Response(502, content=b"bad gateway")
        raise httpx.ConnectError("network down", request=request)

    feeds = (
        RealtimeFeed("vehicles", "https://example.test/vehicles"),
        RealtimeFeed("trips", "https://example.test/trips"),
        RealtimeFeed("alerts", "https://example.test/alerts"),
    )
    spool = BundleSpool(tmp_path, agency="ttc", interval_seconds=300)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        w_id = poll_once(
            client,
            spool,
            feeds=feeds,
            now=datetime(2026, 12, 27, 21, 15, 0, tzinfo=UTC),
        )

    assert w_id == "2026-12-27T21-15-00Z"
    manifest = (spool.pending_dir / w_id / "manifest.jsonl").read_text(encoding="utf-8")
    assert '"feed":"vehicles"' in manifest
    assert '"status_code":200' in manifest
    assert '"error":"HTTP 502"' in manifest
    assert "ConnectError" in manifest
    saved_pbs = list((spool.pending_dir / w_id).rglob("*.pb"))
    assert [p.name for p in saved_pbs] == ["vehicles.pb"]
