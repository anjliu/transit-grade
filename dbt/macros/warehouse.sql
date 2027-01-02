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

{#
  Drop mart and staging objects retired by the observed-event dimensional model.
  dbt does not remove tables after a model is renamed or disabled.
#}
{% macro drop_retired_relations() %}
    {% if execute %}
        {% set statements = [
            "drop view if exists " ~ target.schema ~ "_staging.stg_stop_predictions",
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
