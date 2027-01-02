{#
  Reserved surrogate key for the unknown / not-applicable member of every dimension.
#}
{% macro unknown_key() -%}
    -1
{%- endmacro %}

{#
  Stable positive bigint surrogate key from one or more natural-key expressions.
  Hash collisions are checked by uniqueness tests on the warehouse key.
#}
{% macro surrogate_key(fields) -%}
    (hash(concat_ws('|', {% for field in fields %}{{ field }}::varchar{% if not loop.last %}, {% endif %}{% endfor %})) % 9223372036854775807)::bigint
{%- endmacro %}

{# Convert a timestamptz to the Kimball date_key in local_timezone. #}
{% macro date_key(ts) -%}
    strftime(timezone('{{ var("local_timezone") }}', {{ ts }}), '%Y%m%d')::integer
{%- endmacro %}

{# Convert a timestamptz to the Kimball minute-of-day time_key in local_timezone. #}
{% macro time_key(ts) -%}
    (
        extract(hour from timezone('{{ var("local_timezone") }}', {{ ts }}))::integer * 60
        + extract(minute from timezone('{{ var("local_timezone") }}', {{ ts }}))::integer
    )
{%- endmacro %}

{# Lake partition id matching ingest markers, such as date=2027-01-02/hour=04. #}
{% macro lake_partition_id(date_col='lake_date', hour_col='lake_hour') -%}
    (
        'date=' || strftime({{ date_col }}, '%Y-%m-%d')
        || '/hour=' || lpad(cast({{ hour_col }} as varchar), 2, '0')
    )
{%- endmacro %}

{#
  Incremental predicate for realtime lake hours.
  Prefer partitions written by this ingest. Otherwise load hours newer than
  the watermark already stored on the target table.
#}
{% macro new_realtime_hours(watermark_relation=none, watermark_date='lake_date', watermark_hour='lake_hour') -%}
    {%- set hours = var('incremental_hours', []) -%}
    {%- set watermark = watermark_relation if watermark_relation is not none else this -%}
    {%- if hours | length > 0 -%}
        {{ lake_partition_id() }} in (
            {%- for hour in hours -%}
                '{{ hour }}'{% if not loop.last %}, {% endif %}
            {%- endfor -%}
        )
    {%- else -%}
        {{ lake_partition_id() }} > (
            select coalesce(
                max({{ lake_partition_id(watermark_date, watermark_hour) }}),
                'date=1970-01-01/hour=00'
            )
            from {{ watermark }}
        )
    {%- endif -%}
{%- endmacro %}

{#
  Drop mart and staging objects retired by the observed-event dimensional model.
  dbt does not remove tables after a model is renamed or disabled.
#}
{% macro drop_retired_relations() %}
    {% if execute %}
        {% set statements = [
            "drop view if exists " ~ target.schema ~ "_staging.stg_stop_predictions",
            "drop view if exists " ~ target.schema ~ "_staging.stg_gtfs_stop_times",
            "drop view if exists " ~ target.schema ~ "_staging.stg_service_dates",
            "drop table if exists " ~ target.schema ~ ".fct_stop_events",
            "drop table if exists " ~ target.schema ~ ".dim_routes",
            "drop table if exists " ~ target.schema ~ ".dim_stops",
            "drop table if exists " ~ target.schema ~ ".fct_vehicle_positions",
            "drop table if exists " ~ target.schema ~ ".fct_alerts",
            "drop table if exists " ~ target.schema ~ ".feed_coverage"
        ] %}
        {% for statement in statements %}
            {% do run_query(statement) %}
        {% endfor %}
    {% endif %}
{% endmacro %}
