-- Collection completeness by feed and Toronto hour. Check this before trusting any metric.
{{
    config(
        unique_key=['feed_key', 'date_key', 'hour_time_key']
    )
}}

with fetches as (
    select
        f.*,
        (tm.hour * 60)::integer as hour_time_key
    from {{ ref('fct_feed_fetch') }} as f
    inner join {{ ref('dim_time') }} as tm on tm.time_key = f.time_key
),

touched as (
    select distinct feed_key, date_key, hour_time_key
    from fetches
    {% if is_incremental() and var('incremental_hours', []) | length > 0 %}
    where {{ new_realtime_hours() }}
    {% endif %}
)

select
    f.feed_key,
    f.date_key,
    f.hour_time_key,
    count(*) as polls,
    count(*) filter (where not f.is_success) as failed_polls,
    count(*) filter (where f.entity_count = 0) as empty_polls,
    count(distinct f.feed_timestamp) as distinct_snapshots,
    count(distinct f.time_key) as minutes_covered,
    round(count(distinct f.time_key) / 60.0, 3)::double as hour_coverage,
    round(avg(f.entity_count) filter (where f.entity_count > 0), 1)::double as avg_entities
from fetches as f
inner join touched as t
    on t.feed_key = f.feed_key
    and t.date_key = f.date_key
    and t.hour_time_key = f.hour_time_key
group by 1, 2, 3
