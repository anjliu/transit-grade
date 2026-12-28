from __future__ import annotations

import hashlib
import json
from pathlib import Path

import httpx

from transit_grade.feeds import StaticGtfsPackage
from transit_grade.gtfs import StaticGtfsArchiver
from transit_grade.storage import LocalStorageSink


def test_gtfs_archiver_versions_by_sha256_and_skips_unchanged(tmp_path: Path) -> None:
    zip_v1 = b"PK\x03\x04schedule-version-1"
    zip_v2 = b"PK\x03\x04schedule-version-2"
    current = {"body": zip_v1, "etag": '"etag-1"'}
    get_count = 0

    def handler(request: httpx.Request) -> httpx.Response:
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
