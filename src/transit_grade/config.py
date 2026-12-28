"""Runtime configuration loaded from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class CollectorConfig:
    """Configuration for the 30-second TTC GTFS-RT collector."""

    agency: str
    environment: str
    storage_mode: str  # "s3" or "local"
    s3_bucket: str
    aws_region: str
    data_dir: Path
    local_output_dir: Path
    poll_interval_seconds: int
    bundle_interval_seconds: int
    gtfs_check_interval_seconds: int
    http_timeout_seconds: float
    user_agent: str
    cloudwatch_enabled: bool
    cloudwatch_namespace: str

    @classmethod
    def from_env(cls) -> CollectorConfig:
        storage_mode = os.environ.get("STORAGE_MODE", "s3").strip().lower()
        if storage_mode not in {"s3", "local"}:
            raise ValueError(f"STORAGE_MODE must be 's3' or 'local', got {storage_mode!r}")

        s3_bucket = os.environ.get("S3_BUCKET", "").strip()
        if storage_mode == "s3" and not s3_bucket:
            raise ValueError("S3_BUCKET is required when STORAGE_MODE=s3")

        data_dir = Path(os.environ.get("DATA_DIR", "/data"))
        local_output_dir = Path(
            os.environ.get("LOCAL_OUTPUT_DIR", str(data_dir / "local-archive"))
        )

        poll_interval = int(os.environ.get("POLL_INTERVAL_SECONDS", "30"))
        bundle_interval = int(os.environ.get("BUNDLE_INTERVAL_SECONDS", "300"))
        gtfs_interval = int(os.environ.get("GTFS_CHECK_INTERVAL_SECONDS", "21600"))
        if poll_interval < 5:
            raise ValueError("POLL_INTERVAL_SECONDS must be >= 5")
        if bundle_interval < poll_interval or bundle_interval % 60 != 0:
            raise ValueError(
                "BUNDLE_INTERVAL_SECONDS must be a multiple of 60 and >= POLL_INTERVAL_SECONDS"
            )

        cw_default = "true" if storage_mode == "s3" else "false"
        cloudwatch_enabled = os.environ.get("CLOUDWATCH_ENABLED", cw_default).strip().lower() in {
            "1",
            "true",
            "yes",
        }

        return cls(
            agency=os.environ.get("AGENCY", "ttc").strip().lower(),
            environment=os.environ.get("ENVIRONMENT", "test").strip().lower(),
            storage_mode=storage_mode,
            s3_bucket=s3_bucket,
            aws_region=os.environ.get("AWS_REGION", "us-east-2").strip(),
            data_dir=data_dir,
            local_output_dir=local_output_dir,
            poll_interval_seconds=poll_interval,
            bundle_interval_seconds=bundle_interval,
            gtfs_check_interval_seconds=gtfs_interval,
            http_timeout_seconds=float(os.environ.get("HTTP_TIMEOUT_SECONDS", "15")),
            user_agent=os.environ.get(
                "USER_AGENT",
                "transit-grade-collector/0.1 (+https://github.com/anjliu/transit-grade)",
            ).strip(),
            cloudwatch_enabled=cloudwatch_enabled,
            cloudwatch_namespace=os.environ.get(
                "CLOUDWATCH_NAMESPACE", "TransitGrade/Collector"
            ).strip(),
        )
