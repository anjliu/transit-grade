from __future__ import annotations

from datetime import UTC, datetime

from transit_grade.metrics import CloudWatchMetricsEmitter


class _FakeCloudWatchClient:
    def __init__(self, *, fail: bool = False) -> None:
        self.calls: list[dict[str, object]] = []
        self._fail = fail

    def put_metric_data(self, **kwargs: object) -> None:
        if self._fail:
            raise RuntimeError("CloudWatch throttled")
        self.calls.append(kwargs)


def test_cloudwatch_emitter_sends_heartbeat_and_swallows_errors() -> None:
    emitter = CloudWatchMetricsEmitter.__new__(CloudWatchMetricsEmitter)
    emitter._namespace = "TransitGrade/Collector"
    emitter._environment = "test"
    fake = _FakeCloudWatchClient()
    emitter._client = fake

    ts = datetime(2026, 12, 27, 21, 20, 0, tzinfo=UTC)
    emitter.emit_bundle_uploaded(timestamp=ts, bundle_bytes=12345, failed_feed_fetches=2)

    assert len(fake.calls) == 1
    assert fake.calls[0]["Namespace"] == "TransitGrade/Collector"
    names = [m["MetricName"] for m in fake.calls[0]["MetricData"]]  # type: ignore[index]
    assert names == ["BundleUploaded", "BundleBytes", "PollFetchErrors"]

    # Must not raise when CloudWatch fails.
    emitter._client = _FakeCloudWatchClient(fail=True)
    emitter.emit_bundle_uploaded(timestamp=ts, bundle_bytes=12345, failed_feed_fetches=0)
