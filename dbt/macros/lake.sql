{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ custom_schema_name or target.schema }}
{%- endmacro %}

{% macro realtime(table) -%}
    read_parquet('{{ env_var("TRANSIT_GRADE_LAKE") }}/{{ table }}/date=*/hour=*/*.parquet', hive_partitioning=false)
{%- endmacro %}

{% macro gtfs(table) -%}
    read_parquet('{{ env_var("TRANSIT_GRADE_LAKE") }}/gtfs/{{ table }}/*/*/*.parquet', hive_partitioning=true, union_by_name=true)
{%- endmacro %}

{# GTFS clock times can pass 24:00:00 and count from "noon minus 12h", which survives DST changes. #}
{% macro gtfs_seconds(column) -%}
    (split_part({{ column }}, ':', 1)::int * 3600 + split_part({{ column }}, ':', 2)::int * 60 + split_part({{ column }}, ':', 3)::int)
{%- endmacro %}

{% macro service_time(service_date, seconds) -%}
    (timezone('{{ var("local_timezone") }}', {{ service_date }}::timestamp + interval 12 hour) - interval 12 hour + to_seconds({{ seconds }}))
{%- endmacro %}
