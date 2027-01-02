{#
  Resolve the Parquet lake directory for the active dbt target.
  prod reads TRANSIT_GRADE_PROD_ROOT/lake. Every other target, including the
  default dev target, reads TRANSIT_GRADE_LAKE.
#}
{%- macro lake_root() -%}
{%- if target.name == "prod" -%}
{{- env_var("TRANSIT_GRADE_PROD_ROOT") }}/lake
{%- else -%}
{{- env_var("TRANSIT_GRADE_LAKE") -}}
{%- endif -%}
{%- endmacro -%}

{#
  Read every hourly Parquet file for one decoded realtime table, such as
  vehicle_positions, stop_predictions, alerts, or feed_fetches.
  Files live at <lake>/<table>/date=YYYY-MM-DD/hour=HH/*.parquet.
  Hive partition columns are left off; the files already store those timestamps.
#}
{% macro realtime(table) -%}
    read_parquet('{{ lake_root() }}/{{ table }}/date=*/hour=*/*.parquet', hive_partitioning=false)
{%- endmacro %}

{#
  Read every archived GTFS Parquet file for one static table, such as routes,
  trips, stops, stop_times, calendar, calendar_dates, or feed_info.
  Files live at <lake>/gtfs/<table>/gtfs_feed=<feed>/gtfs_sha=<sha>/*.parquet.
  Hive partitioning adds gtfs_feed and gtfs_sha. union_by_name keeps older
  schedule versions readable when later files add columns.
#}
{% macro gtfs(table) -%}
    read_parquet('{{ lake_root() }}/gtfs/{{ table }}/*/*/*.parquet', hive_partitioning=true, union_by_name=true)
{%- endmacro %}

{#
  Convert a GTFS HH:MM:SS clock string into seconds after the service-day origin.
  Hours may be 24 or greater, because GTFS keeps overnight trips on the same
  service date instead of wrapping at midnight.
#}
{% macro gtfs_seconds(column) -%}
    (split_part({{ column }}, ':', 1)::int * 3600 + split_part({{ column }}, ':', 2)::int * 60 + split_part({{ column }}, ':', 3)::int)
{%- endmacro %}

{#
  Turn a service date plus GTFS seconds into a timestamptz in local_timezone.
  GTFS counts those seconds from noon minus 12 hours on the service date, not
  from local midnight, so the same offset still works on DST change days.
#}
{% macro service_time(service_date, seconds) -%}
    (timezone('{{ var("local_timezone") }}', {{ service_date }}::timestamp + interval 12 hour) - interval 12 hour + to_seconds({{ seconds }}))
{%- endmacro %}
