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
  vehicle_positions, alerts, or feed_fetches.
  Files live at <lake>/<table>/date=YYYY-MM-DD/hour=HH/*.parquet.
  Hive partitioning exposes the lake date and hour so incremental models can
  read only newly ingested partitions.
#}
{% macro realtime(table) -%}
    read_parquet(
        '{{ lake_root() }}/{{ table }}/date=*/hour=*/*.parquet',
        hive_partitioning=true,
        union_by_name=true
    )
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
