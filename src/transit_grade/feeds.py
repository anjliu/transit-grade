"""TTC GTFS-RT feed definitions and CKAN static GTFS package metadata."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class RealtimeFeed:
    name: str
    url: str
    extension: str = "pb"


@dataclass(frozen=True)
class StaticGtfsPackage:
    name: str
    ckan_package_id: str


CKAN_PACKAGE_SHOW_URL = (
    "https://ckan0.cf.opendata.inter.prod-toronto.ca/api/3/action/package_show"
)

TTC_REALTIME_FEEDS: tuple[RealtimeFeed, ...] = (
    RealtimeFeed(name="vehicles", url="https://bustime.ttc.ca/gtfsrt/vehicles"),
    RealtimeFeed(name="trips", url="https://bustime.ttc.ca/gtfsrt/trips"),
    RealtimeFeed(name="alerts", url="https://bustime.ttc.ca/gtfsrt/alerts"),
    RealtimeFeed(
        name="subway_trips",
        url="https://gtfsrt.ttc.ca/trips/subway?format=binary",
    ),
)

TTC_STATIC_GTFS_PACKAGES: tuple[StaticGtfsPackage, ...] = (
    StaticGtfsPackage(
        name="surface",
        ckan_package_id="surface-routes-and-schedules-for-bustime",
    ),
    StaticGtfsPackage(
        name="merged",
        ckan_package_id="merged-gtfs-ttc-routes-and-schedules",
    ),
)
