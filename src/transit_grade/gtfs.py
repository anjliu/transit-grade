"""Static GTFS schedule resolver and SHA-256 versioned archiver via Toronto Open Data CKAN."""

from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path

import httpx

from transit_grade.feeds import CKAN_PACKAGE_SHOW_URL, StaticGtfsPackage
from transit_grade.storage import StorageSink

logger = logging.getLogger(__name__)


@dataclass
class GtfsFeedState:
    sha256: str
    etag: str | None
    last_modified: str | None
    resource_url: str
    uploaded_at_utc: str
    s3_key: str


def resolve_ckan_zip_url(client: httpx.Client, package_id: str) -> tuple[str, str]:
    """Resolve the current ZIP resource URL and filename from Toronto Open Data CKAN."""
    resp = client.get(CKAN_PACKAGE_SHOW_URL, params={"id": package_id})
    resp.raise_for_status()
    payload = resp.json()
    if not payload.get("success"):
        raise RuntimeError(f"CKAN package_show failed for {package_id}: {payload}")
    resources = payload["result"].get("resources", [])
    for resource in resources:
        fmt = str(resource.get("format", "")).strip().upper()
        url = str(resource.get("url", "")).strip()
        if fmt == "ZIP" and url:
            filename = url.rsplit("/", 1)[-1] or f"{package_id}.zip"
            return url, filename
    raise RuntimeError(f"No ZIP resource found in CKAN package {package_id}")


class StaticGtfsArchiver:
    """Checks Surface and Merged GTFS packages and uploads new schedule versions by SHA-256."""

    def __init__(self, data_dir: Path, agency: str) -> None:
        self._agency = agency
        self._state_dir = data_dir / "state"
        self._tmp_dir = data_dir / "spool" / "gtfs_tmp"
        self._state_dir.mkdir(parents=True, exist_ok=True)
        self._tmp_dir.mkdir(parents=True, exist_ok=True)
        self._state_path = self._state_dir / "gtfs_state.json"

    def load_state(self) -> dict[str, GtfsFeedState]:
        if not self._state_path.exists():
            return {}
        raw = json.loads(self._state_path.read_text(encoding="utf-8"))
        return {name: GtfsFeedState(**vals) for name, vals in raw.items()}

    def save_state(self, state: dict[str, GtfsFeedState]) -> None:
        tmp = self._state_path.with_suffix(".json.tmp")
        serialized = {name: asdict(val) for name, val in state.items()}
        tmp.write_text(json.dumps(serialized, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        tmp.replace(self._state_path)

    def sync_all(
        self,
        client: httpx.Client,
        sink: StorageSink,
        packages: tuple[StaticGtfsPackage, ...],
    ) -> list[str]:
        """Check every configured static GTFS package and upload any changed schedule zip."""
        state = self.load_state()
        uploaded_keys: list[str] = []
        for pkg in packages:
            try:
                key = self._sync_one(client, sink, pkg, state)
                if key:
                    uploaded_keys.append(key)
            except Exception:
                logger.exception("Failed syncing static GTFS package %s", pkg.ckan_package_id)
        return uploaded_keys

    def _sync_one(
        self,
        client: httpx.Client,
        sink: StorageSink,
        pkg: StaticGtfsPackage,
        state: dict[str, GtfsFeedState],
    ) -> str | None:
        url, filename = resolve_ckan_zip_url(client, pkg.ckan_package_id)
        head = client.head(url, follow_redirects=True)
        head.raise_for_status()
        etag = head.headers.get("etag")
        last_modified = head.headers.get("last-modified")

        prev = state.get(pkg.name)
        if prev is not None and (
            (etag and prev.etag == etag)
            or (not etag and last_modified and prev.last_modified == last_modified)
        ):
            logger.info(
                "Static GTFS %s unchanged (etag=%s, last_modified=%s)",
                pkg.name,
                etag,
                last_modified,
            )
            return None

        # Stream the ~80-115 MB zip directly to disk in 64 KB chunks so RAM stays flat on t4g.nano.
        tmp_zip = self._tmp_dir / f"{pkg.name}.zip.tmp"
        digest = hashlib.sha256()
        byte_size = 0
        try:
            with client.stream("GET", url, follow_redirects=True, timeout=120.0) as resp:
                resp.raise_for_status()
                with tmp_zip.open("wb") as fh:
                    for chunk in resp.iter_bytes(chunk_size=65536):
                        fh.write(chunk)
                        digest.update(chunk)
                        byte_size += len(chunk)

            sha256 = digest.hexdigest()
            now_iso = datetime.now(UTC).isoformat()

            if prev is not None and prev.sha256 == sha256:
                logger.info(
                    "Static GTFS %s content hash unchanged (%s); updating header cache",
                    pkg.name,
                    sha256[:12],
                )
                state[pkg.name] = GtfsFeedState(
                    sha256=sha256,
                    etag=etag,
                    last_modified=last_modified,
                    resource_url=url,
                    uploaded_at_utc=prev.uploaded_at_utc,
                    s3_key=prev.s3_key,
                )
                self.save_state(state)
                return None

            prefix = f"gtfs/agency={self._agency}/feed={pkg.name}/sha256={sha256}"
            zip_key = f"{prefix}/{filename}"
            meta_key = f"{prefix}/metadata.json"

            sink.upload_file(
                local_path=tmp_zip,
                key=zip_key,
                content_type="application/zip",
                metadata={"sha256": sha256, "package_id": pkg.ckan_package_id},
            )
            metadata_doc = {
                "agency": self._agency,
                "feed": pkg.name,
                "ckan_package_id": pkg.ckan_package_id,
                "resource_url": url,
                "filename": filename,
                "etag": etag,
                "last_modified": last_modified,
                "sha256": sha256,
                "byte_size": byte_size,
                "archived_at_utc": now_iso,
            }
            sink.upload_bytes(
                payload=(json.dumps(metadata_doc, indent=2, sort_keys=True) + "\n").encode("utf-8"),
                key=meta_key,
                content_type="application/json",
                metadata={"sha256": sha256},
            )

            state[pkg.name] = GtfsFeedState(
                sha256=sha256,
                etag=etag,
                last_modified=last_modified,
                resource_url=url,
                uploaded_at_utc=now_iso,
                s3_key=zip_key,
            )
            self.save_state(state)
            logger.info(
                "Archived static GTFS %s (%d bytes, sha256=%s) -> %s",
                pkg.name,
                byte_size,
                sha256[:12],
                zip_key,
            )
            return zip_key
        finally:
            if tmp_zip.exists():
                tmp_zip.unlink()
