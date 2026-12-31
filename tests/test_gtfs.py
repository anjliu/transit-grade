from __future__ import annotations

import hashlib
import json
from pathlib import Path

import httpx

from transit_grade.feeds import StaticGtfsPackage
from transit_grade.gtfs import StaticGtfsArchiver
from transit_grade.storage import LocalStorageSink


def test_gtfs_archiver_versions_by_sha256_and_skips_unchanged(tmp_path: Path) -> None:
    """Test StaticGtfsArchiver.sync_all.

    Expected behaviour: sync_all downloads a schedule zip only when the remote
    ETag has changed. A new zip is stored under its SHA-256 digest. An unchanged
    ETag skips the download and uploads nothing.

    How the test works: a fake HTTP transport serves a CKAN catalog, HEAD ETag
    checks, and the current zip bytes. The test calls sync_all three times:
    first with version 1, then again with the same ETag, then with a new ETag
    and new bytes. It checks the returned archive keys, the metadata SHA-256,
    and that the zip was downloaded only on the first and third calls.
    """
    zip_v1 = b"PK\x03\x04schedule-version-1"
    zip_v2 = b"PK\x03\x04schedule-version-2"
    current = {"body": zip_v1, "etag": '"etag-1"'}
    get_count = 0

    def handler(request: httpx.Request) -> httpx.Response:
        """Serve a fake CKAN catalog, ETag checks, and the current schedule zip."""
        nonlocal get_count
        if "package_show" in str(request.url):
            return httpx.Response(
                200,
                json={
                    "success": True,
                    "result": {
                        "resources": [
                            {
                                "format": "ZIP",
                                "url": "https://ckan.test/download/SurfaceGTFS.zip",
                            }
                        ]
                    },
                },
            )
        if request.method == "HEAD":
            return httpx.Response(200, headers={"etag": current["etag"]})
        get_count += 1
        return httpx.Response(200, content=current["body"], headers={"etag": current["etag"]})

    pkg = (StaticGtfsPackage(name="surface", ckan_package_id="surface-test"),)
    archiver = StaticGtfsArchiver(tmp_path, agency="ttc")
    sink = LocalStorageSink(tmp_path / "archive")

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        # First sync downloads and archives v1.
        keys1 = archiver.sync_all(client, sink, pkg)
        sha1 = hashlib.sha256(zip_v1).hexdigest()
        assert keys1 == [f"gtfs/agency=ttc/feed=surface/sha256={sha1}/SurfaceGTFS.zip"]
        assert get_count == 1

        meta_path = (
            tmp_path / "archive" / f"gtfs/agency=ttc/feed=surface/sha256={sha1}/metadata.json"
        )
        assert json.loads(meta_path.read_text(encoding="utf-8"))["sha256"] == sha1

        # Second sync with same ETag skips GET completely.
        keys2 = archiver.sync_all(client, sink, pkg)
        assert keys2 == []
        assert get_count == 1

        # Third sync with new ETag + new bytes archives v2.
        current["etag"] = '"etag-2"'
        current["body"] = zip_v2
        keys3 = archiver.sync_all(client, sink, pkg)
        sha2 = hashlib.sha256(zip_v2).hexdigest()
        assert keys3 == [f"gtfs/agency=ttc/feed=surface/sha256={sha2}/SurfaceGTFS.zip"]
        assert get_count == 2
