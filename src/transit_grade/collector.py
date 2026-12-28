"""Main 30-second TTC GTFS-RT polling loop with 5-minute bundled S3 uploads."""

from __future__ import annotations

import hashlib
import logging
import signal
import sys
import time
from datetime import UTC, datetime

import httpx

from transit_grade.bundler import BundleSpool, FeedFetchRecord
from transit_grade.config import CollectorConfig
from transit_grade.feeds import (
    TTC_REALTIME_FEEDS,
    TTC_STATIC_GTFS_PACKAGES,
    RealtimeFeed,
)
from transit_grade.gtfs import StaticGtfsArchiver
from transit_grade.metrics import (
    CloudWatchMetricsEmitter,
    MetricsEmitter,
    NoopMetricsEmitter,
)
from transit_grade.storage import LocalStorageSink, S3StorageSink, StorageSink

logger = logging.getLogger(__name__)


def fetch_feed(client: httpx.Client, feed: RealtimeFeed) -> tuple[bytes | None, FeedFetchRecord]:
    """Fetch one GTFS-RT feed and capture full metadata, including failures."""
    started = time.monotonic()
    fetched_at = datetime.now(UTC).isoformat()
    try:
        resp = client.get(feed.url)
        elapsed_ms = int((time.monotonic() - started) * 1000)
        body = resp.content
        if resp.status_code == 200 and body:
            digest = hashlib.sha256(body).hexdigest()
            record = FeedFetchRecord(
                feed=feed.name,
                url=feed.url,
                fetched_at_utc=fetched_at,
                status_code=resp.status_code,
                byte_length=len(body),
                sha256=digest,
                elapsed_ms=elapsed_ms,
                etag=resp.headers.get("etag"),
                last_modified=resp.headers.get("last-modified"),
                http_date=resp.headers.get("date"),
                content_type=resp.headers.get("content-type"),
                file_relpath=None,
                error=None,
            )
            return body, record

        error_msg = f"HTTP {resp.status_code}" if resp.status_code != 200 else "Empty response body"
        record = FeedFetchRecord(
            feed=feed.name,
            url=feed.url,
            fetched_at_utc=fetched_at,
            status_code=resp.status_code,
            byte_length=len(body),
            sha256=hashlib.sha256(body).hexdigest() if body else None,
            elapsed_ms=elapsed_ms,
            etag=resp.headers.get("etag"),
            last_modified=resp.headers.get("last-modified"),
            http_date=resp.headers.get("date"),
            content_type=resp.headers.get("content-type"),
            file_relpath=None,
            error=error_msg,
        )
        return None, record
    except Exception as exc:
        elapsed_ms = int((time.monotonic() - started) * 1000)
        record = FeedFetchRecord(
            feed=feed.name,
            url=feed.url,
            fetched_at_utc=fetched_at,
            status_code=None,
            byte_length=0,
            sha256=None,
            elapsed_ms=elapsed_ms,
            etag=None,
            last_modified=None,
            http_date=None,
            content_type=None,
            file_relpath=None,
            error=f"{type(exc).__name__}: {exc}",
        )
        return None, record


def poll_once(
    client: httpx.Client,
    spool: BundleSpool,
    feeds: tuple[RealtimeFeed, ...] = TTC_REALTIME_FEEDS,
    now: datetime | None = None,
) -> str:
    """Poll all configured feeds once and persist payloads + manifest entry to disk."""
    poll_time = now or datetime.now(UTC)
    payloads: dict[str, bytes] = {}
    records: list[FeedFetchRecord] = []
    for feed in feeds:
        body, rec = fetch_feed(client, feed)
        if body is not None:
            payloads[feed.name] = body
        else:
            logger.warning("Feed %s fetch failed: %s", feed.name, rec.error)
        records.append(rec)
    return spool.record_poll(poll_time, payloads, records)


def build_sink(cfg: CollectorConfig) -> StorageSink:
    if cfg.storage_mode == "s3":
        return S3StorageSink(bucket=cfg.s3_bucket, region=cfg.aws_region)
    return LocalStorageSink(root_dir=cfg.local_output_dir)


def build_metrics(cfg: CollectorConfig) -> MetricsEmitter:
    if cfg.cloudwatch_enabled:
        return CloudWatchMetricsEmitter(
            namespace=cfg.cloudwatch_namespace,
            environment=cfg.environment,
            region=cfg.aws_region,
        )
    return NoopMetricsEmitter()


def run_collector(cfg: CollectorConfig) -> None:
    """Run the always-on collector loop until SIGTERM/SIGINT."""
    stop_requested = False

    def _handle_signal(signum: int, _frame: object) -> None:
        nonlocal stop_requested
        logger.info("Received signal %d; finishing current cycle and shutting down", signum)
        stop_requested = True

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    spool = BundleSpool(
        data_dir=cfg.data_dir,
        agency=cfg.agency,
        interval_seconds=cfg.bundle_interval_seconds,
    )
    sink = build_sink(cfg)
    metrics = build_metrics(cfg)
    gtfs_archiver = StaticGtfsArchiver(data_dir=cfg.data_dir, agency=cfg.agency)

    logger.info(
        "Starting transit-grade collector "
        "(env=%s, mode=%s, target=%s, region=%s, poll=%ds, bundle=%ds)",
        cfg.environment,
        cfg.storage_mode,
        cfg.s3_bucket or cfg.local_output_dir,
        cfg.aws_region,
        cfg.poll_interval_seconds,
        cfg.bundle_interval_seconds,
    )

    last_gtfs_check = 0.0
    next_poll_mono = time.monotonic()

    with httpx.Client(
        timeout=httpx.Timeout(cfg.http_timeout_seconds),
        headers={"User-Agent": cfg.user_agent},
        follow_redirects=True,
    ) as client:
        # Flush any closed windows left on EBS from a prior crash/restart.
        boot_now = datetime.now(UTC)
        spool.pack_closed_windows(boot_now)
        spool.upload_ready_bundles(sink, metrics, boot_now)

        while not stop_requested:
            now_mono = time.monotonic()
            gtfs_due = (
                last_gtfs_check == 0.0
                or (now_mono - last_gtfs_check) >= cfg.gtfs_check_interval_seconds
            )
            if gtfs_due:
                gtfs_archiver.sync_all(client, sink, TTC_STATIC_GTFS_PACKAGES)
                last_gtfs_check = time.monotonic()

            poll_now = datetime.now(UTC)
            poll_once(client, spool, TTC_REALTIME_FEEDS, now=poll_now)

            # Pack and upload completed 5-minute windows and retry any prior failures.
            flush_now = datetime.now(UTC)
            spool.pack_closed_windows(flush_now)
            spool.upload_ready_bundles(sink, metrics, flush_now)

            next_poll_mono += cfg.poll_interval_seconds
            now_after = time.monotonic()
            if next_poll_mono < now_after:
                # Avoid burst catch-up polls after a long pause/GTFS download.
                next_poll_mono = now_after + cfg.poll_interval_seconds

            while not stop_requested and time.monotonic() < next_poll_mono:
                remaining = next_poll_mono - time.monotonic()
                time.sleep(min(1.0, max(0.0, remaining)))

        # Graceful shutdown: upload any ready bundles already packed; leave open window in pending/
        # so the restarted container continues or closes it cleanly on boot.
        end_now = datetime.now(UTC)
        spool.pack_closed_windows(end_now)
        spool.upload_ready_bundles(sink, metrics, end_now)
        logger.info("Collector stopped cleanly")


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stdout,
    )
    cfg = CollectorConfig.from_env()
    run_collector(cfg)


if __name__ == "__main__":
    main()
