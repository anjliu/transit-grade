# Observed-event dimensional model

This warehouse models records the TTC feeds actually observed: vehicle GPS reports, service alerts, and collector polls. Trip-update payloads remain in the raw archive. The pipeline records those polls in `fct_feed_fetch` and does not decode stop predictions. GTFS shape points stay in the lake for later visualization. Inferred stop visits from `STOPPED_AT` reports can be added later.

Marts live in the `transit` schema. Staging stays in `transit_staging`. Every dimension has an unknown member with key `-1`. Facts always store resolvable foreign keys. Those keys are checked with relationship tests: DuckDB cannot merge an incremental parent row while a child table still holds a foreign key to it. Mart tables are incremental and merge on their primary keys. Incremental runs read newly ingested lake hours and GTFS versions, using the lake `date`/`hour` partitions and source timestamps such as `feed_timestamp`, `fetched_at`, `last_seen_at`, and `archived_at`.

Paste either Mermaid block into draw.io with **Arrange > Insert > Advanced > Mermaid**. Dimension tables are blue. Reference tables are amber. Fact and aggregate tables are green. Bridge tables are purple.

## ERD

```mermaid
erDiagram
  dim_mode ||--o{ dim_route : mode_key
  dim_route_type ||--o{ dim_route : route_type_key
  dim_mode ||--o{ dim_stop : mode_key
  dim_location_type ||--o{ dim_stop : location_type_key
  dim_stop ||--o{ dim_stop : parent_stop_key
  dim_route ||--o{ dim_trip : route_key
  dim_direction ||--o{ dim_trip : direction_key

  dim_date ||--o{ fct_vehicle_position : date_key
  dim_time ||--o{ fct_vehicle_position : time_key
  dim_mode ||--o{ fct_vehicle_position : mode_key
  dim_vehicle ||--o{ fct_vehicle_position : vehicle_key
  dim_route ||--o{ fct_vehicle_position : route_key
  dim_trip ||--o{ fct_vehicle_position : trip_key
  dim_stop ||--o{ fct_vehicle_position : stop_key
  dim_vehicle_status ||--o{ fct_vehicle_position : vehicle_status_key
  dim_occupancy_status ||--o{ fct_vehicle_position : occupancy_status_key
  dim_schedule_relationship ||--o{ fct_vehicle_position : schedule_relationship_key

  dim_date ||--o{ fct_alert : first_seen_date_key
  dim_time ||--o{ fct_alert : first_seen_time_key
  dim_alert_cause ||--o{ fct_alert : alert_cause_key
  dim_alert_effect ||--o{ fct_alert : alert_effect_key
  fct_alert ||--o{ bridge_alert_route : alert_key
  dim_route ||--o{ bridge_alert_route : route_key
  fct_alert ||--o{ bridge_alert_stop : alert_key
  dim_stop ||--o{ bridge_alert_stop : stop_key

  dim_date ||--o{ fct_feed_fetch : date_key
  dim_time ||--o{ fct_feed_fetch : time_key
  dim_feed ||--o{ fct_feed_fetch : feed_key
  dim_feed ||--o{ agg_feed_coverage : feed_key
  dim_date ||--o{ agg_feed_coverage : date_key

  dim_date {
    int date_key PK
    date calendar_date
    int year
    int month
    int day_of_week
    boolean is_weekend
  }
  dim_time {
    int time_key PK
    int hour
    int minute
    string period_of_day
  }
  dim_mode {
    int mode_key PK
    string mode
  }
  dim_route_type {
    int route_type_key PK
    int route_type
    string route_type_name
  }
  dim_route {
    bigint route_key PK
    int mode_key FK
    int route_type_key FK
    string route_id
    string route_short_name
    string route_long_name
  }
  dim_location_type {
    int location_type_key PK
    int location_type
    string location_type_name
  }
  dim_stop {
    bigint stop_key PK
    int mode_key FK
    int location_type_key FK
    bigint parent_stop_key FK
    string stop_id
    string canonical_stop_id
    string stop_name
    double stop_lat
    double stop_lon
  }
  dim_direction {
    int direction_key PK
    int direction_id
  }
  dim_trip {
    bigint trip_key PK
    bigint route_key FK
    int direction_key FK
    string trip_id
    string gtfs_sha
    date valid_from
    date valid_to
    string trip_headsign
  }
  dim_vehicle {
    bigint vehicle_key PK
    string vehicle_id
  }
  dim_vehicle_status {
    bigint vehicle_status_key PK
    string current_status
  }
  dim_occupancy_status {
    bigint occupancy_status_key PK
    string occupancy_status
  }
  dim_schedule_relationship {
    bigint schedule_relationship_key PK
    string schedule_relationship
  }
  dim_feed {
    bigint feed_key PK
    string feed
  }
  dim_alert_cause {
    bigint alert_cause_key PK
    string cause
  }
  dim_alert_effect {
    bigint alert_effect_key PK
    string effect
  }
  fct_vehicle_position {
    bigint vehicle_position_key PK
    int date_key FK
    int time_key FK
    int mode_key FK
    bigint vehicle_key FK
    bigint route_key FK
    bigint trip_key FK
    bigint stop_key FK
    bigint vehicle_status_key FK
    bigint occupancy_status_key FK
    bigint schedule_relationship_key FK
    string vehicle_id
    timestamptz vehicle_timestamp
    double latitude
    double longitude
    double speed_mps
    int report_age_seconds
  }
  fct_alert {
    bigint alert_key PK
    int first_seen_date_key FK
    int first_seen_time_key FK
    int last_seen_date_key FK
    int last_seen_time_key FK
    bigint alert_cause_key FK
    bigint alert_effect_key FK
    string alert_id
    string description_text
    int duration_seconds
  }
  bridge_alert_route {
    bigint alert_key PK
    bigint route_key PK
  }
  bridge_alert_stop {
    bigint alert_key PK
    bigint stop_key PK
  }
  fct_feed_fetch {
    bigint feed_fetch_key PK
    int date_key FK
    int time_key FK
    bigint feed_key FK
    timestamptz poll_started_at
    int elapsed_ms
    int entity_count
    boolean is_success
  }
  agg_feed_coverage {
    bigint feed_key PK
    int date_key PK
    int hour_time_key PK
    int polls
    int failed_polls
    double hour_coverage
  }

  classDef dim fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a
  classDef ref fill:#fef3c7,stroke:#d97706,color:#92400e
  classDef fact fill:#dcfce7,stroke:#15803d,color:#14532d
  classDef bridge fill:#f3e8ff,stroke:#7e22ce,color:#581c87
  class dim_date,dim_time,dim_route,dim_stop,dim_trip,dim_vehicle dim
  class dim_mode,dim_route_type,dim_location_type,dim_direction,dim_vehicle_status,dim_occupancy_status,dim_schedule_relationship,dim_feed,dim_alert_cause,dim_alert_effect ref
  class fct_vehicle_position,fct_alert,fct_feed_fetch,agg_feed_coverage fact
  class bridge_alert_route,bridge_alert_stop bridge
```

## Data flow

```mermaid
flowchart TD
  archive[Raw archive and GTFS snapshots]
  lake[Parquet lake]
  stgRt[transit_staging realtime views]
  stgGtfs[transit_staging GTFS views]
  dateTime[dim_date and dim_time]
  lookups[Lookup dims: mode, route type, location type, status, occupancy, schedule relationship, feed, cause, effect, direction]
  coreDims[dim_route, dim_stop, dim_vehicle, dim_trip]
  fctGps[fct_vehicle_position]
  fctAlert[fct_alert]
  bridges[bridge_alert_route and bridge_alert_stop]
  fctFetch[fct_feed_fetch]
  aggCov[agg_feed_coverage]
  viz[Visualization and analytics]

  archive --> lake
  lake --> stgRt
  lake --> stgGtfs
  stgRt --> dateTime
  stgGtfs --> dateTime
  stgGtfs --> lookups
  stgRt --> lookups
  lookups --> coreDims
  stgGtfs --> coreDims
  stgRt --> coreDims
  dateTime --> fctGps
  coreDims --> fctGps
  lookups --> fctGps
  stgRt --> fctGps
  dateTime --> fctAlert
  lookups --> fctAlert
  stgRt --> fctAlert
  fctAlert --> bridges
  coreDims --> bridges
  dateTime --> fctFetch
  lookups --> fctFetch
  stgRt --> fctFetch
  fctFetch --> aggCov
  fctGps --> viz
  fctAlert --> viz
  bridges --> viz
  aggCov --> viz
  coreDims --> viz
  dateTime --> viz

  classDef dim fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a
  classDef ref fill:#fef3c7,stroke:#d97706,color:#92400e
  classDef fact fill:#dcfce7,stroke:#15803d,color:#14532d
  classDef bridge fill:#f3e8ff,stroke:#7e22ce,color:#581c87
  class dateTime,coreDims dim
  class lookups ref
  class fctGps,fctAlert,fctFetch,aggCov fact
  class bridges bridge
```

## Keys

| Table | Primary key | Other unique grain |
| --- | --- | --- |
| `dim_date` | `date_key` | `calendar_date` |
| `dim_time` | `time_key` | minute of day |
| `dim_route` | `route_key` | `mode`, `route_id` |
| `dim_stop` | `stop_key` | `mode`, `stop_id` |
| `dim_trip` | `trip_key` | `gtfs_feed`, `gtfs_sha`, `trip_id` |
| `dim_vehicle` | `vehicle_key` | `vehicle_id`; `first_seen_at`, `last_seen_at` |
| `dim_route`, `dim_stop`, `dim_trip` | see above | `archived_at` from the GTFS version |
| `fct_vehicle_position` | `vehicle_position_key` | `vehicle_id`, `vehicle_timestamp` |
| `fct_alert` | `alert_key` | `alert_id`, `description_text` |
| `fct_feed_fetch` | `feed_fetch_key` | `feed`, `poll_started_at`, `fetched_at` |
| `bridge_alert_route` | `alert_key`, `route_key` | |
| `bridge_alert_stop` | `alert_key`, `stop_key` | |
| `agg_feed_coverage` | `feed_key`, `date_key`, `hour_time_key` | |
