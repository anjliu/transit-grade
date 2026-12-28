"""Object storage sinks (write-only S3 and local dry-run sink)."""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import Protocol


class StorageSink(Protocol):
    """Write-only archive destination."""

    def upload_file(
        self,
        local_path: Path,
        key: str,
        content_type: str,
        metadata: dict[str, str] | None = None,
    ) -> None: ...

    def upload_bytes(
        self,
        payload: bytes,
        key: str,
        content_type: str,
        metadata: dict[str, str] | None = None,
    ) -> None: ...


class S3StorageSink:
    """Uploads files to S3 using only s3:PutObject (compatible with write-only IAM)."""

    def __init__(self, bucket: str, region: str) -> None:
        import boto3

        self._bucket = bucket
        self._client = boto3.client("s3", region_name=region)

    def upload_file(
        self,
        local_path: Path,
        key: str,
        content_type: str,
        metadata: dict[str, str] | None = None,
    ) -> None:
        extra_args: dict[str, object] = {"ContentType": content_type}
        if metadata:
            extra_args["Metadata"] = metadata
        # boto3 upload_file uses PutObject (and multipart PutObject for large GTFS zips),
        # never calling GetObject, ListBucket, or DeleteObject.
        self._client.upload_file(str(local_path), self._bucket, key, ExtraArgs=extra_args)

    def upload_bytes(
        self,
        payload: bytes,
        key: str,
        content_type: str,
        metadata: dict[str, str] | None = None,
    ) -> None:
        kwargs: dict[str, object] = {
            "Bucket": self._bucket,
            "Key": key,
            "Body": payload,
            "ContentType": content_type,
        }
        if metadata:
            kwargs["Metadata"] = metadata
        self._client.put_object(**kwargs)


class LocalStorageSink:
    """Writes archived objects to a local directory for dry runs and tests."""

    def __init__(self, root_dir: Path) -> None:
        self._root = root_dir
        self._root.mkdir(parents=True, exist_ok=True)

    def upload_file(
        self,
        local_path: Path,
        key: str,
        content_type: str,
        metadata: dict[str, str] | None = None,
    ) -> None:
        del content_type, metadata
        dest = self._root / key
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_suffix(dest.suffix + ".tmp")
        shutil.copy2(local_path, tmp)
        tmp.replace(dest)

    def upload_bytes(
        self,
        payload: bytes,
        key: str,
        content_type: str,
        metadata: dict[str, str] | None = None,
    ) -> None:
        del content_type, metadata
        dest = self._root / key
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_suffix(dest.suffix + ".tmp")
        tmp.write_bytes(payload)
        tmp.replace(dest)
