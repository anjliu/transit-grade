from __future__ import annotations

from datetime import UTC, datetime

from transit_grade.metrics import CloudWatchMetricsEmitter


class _FakeCloudWatchClient:
    """CloudWatch client double that records metric calls or raises on demand."""

    def __init__(self, *, fail: bool = False) -> None:
        """Optionally fail every metric publish, to simulate a CloudWatch error."""
        self.calls: list[dict[str, object]] = []
        self._fail = fail

    def put_metric_data(self, **kwargs: object) -> None:
        """Store the metric payload, or raise if this client was created to fail."""
        if self._fail:
            raise RuntimeError("CloudWatch throttled")
        self.calls.append(kwargs)


def test_cloudwatch_emitter_sends_heartbeat_and_swallows_errors() -> None:
    """
    For testing CloudWatchMetricsEmitter.emit_bundle_uploaded.

    Expected behaviour: emit_bundle_uploaded publishes one CloudWatch
    put_metric_data call containing BundleUploaded, BundleBytes, and
    PollFetchErrors in the TransitGrade/Collector namespace. If that CloudWatch
    call fails, emit_bundle_uploaded logs the error and returns without raising.

    How the test works: the test creates the emitter without a real boto3
    client and assigns _FakeCloudWatchClient as emitter._client. It calls
    emit_bundle_uploaded once and checks the recorded namespace and metric
    names. It then swaps in a fake client that raises and calls
    emit_bundle_uploaded again; the test passes if that second call returns.
    """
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
