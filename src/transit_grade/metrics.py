"""Direct CloudWatch heartbeat metric emitter (avoids running CloudWatch Agent on t4g.nano)."""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Protocol

logger = logging.getLogger(__name__)


class MetricsEmitter(Protocol):
    """Emits collector upload heartbeat metrics."""

    def emit_bundle_uploaded(
        self,
        *,
        timestamp: datetime,
        bundle_bytes: int,
        failed_feed_fetches: int,
    ) -> None: ...


class CloudWatchMetricsEmitter:
    """Calls cloudwatch:PutMetricData directly for upload heartbeat alarms."""

    def __init__(self, namespace: str, environment: str, region: str) -> None:
        import boto3

        self._namespace = namespace
        self._environment = environment
        self._client = boto3.client("cloudwatch", region_name=region)

    def emit_bundle_uploaded(
        self,
        *,
        timestamp: datetime,
        bundle_bytes: int,
        failed_feed_fetches: int,
    ) -> None:
        dims = [{"Name": "Environment", "Value": self._environment}]
        metric_data = [
            {
                "MetricName": "BundleUploaded",
                "Dimensions": dims,
                "Timestamp": timestamp,
                "Value": 1.0,
                "Unit": "Count",
            },
            {
                "MetricName": "BundleBytes",
                "Dimensions": dims,
                "Timestamp": timestamp,
                "Value": float(bundle_bytes),
                "Unit": "Bytes",
            },
            {
                "MetricName": "PollFetchErrors",
                "Dimensions": dims,
                "Timestamp": timestamp,
                "Value": float(failed_feed_fetches),
                "Unit": "Count",
            },
        ]
        try:
            self._client.put_metric_data(Namespace=self._namespace, MetricData=metric_data)
        except Exception:
            # Never fail or roll back a successful S3 archive because of a telemetry error.
            logger.exception("Failed to emit CloudWatch heartbeat metric")


class NoopMetricsEmitter:
    """No-op emitter used for local dry runs and unit tests."""

    def emit_bundle_uploaded(
        self,
        *,
        timestamp: datetime,
        bundle_bytes: int,
        failed_feed_fetches: int,
    ) -> None:
        del timestamp, bundle_bytes, failed_feed_fetches
