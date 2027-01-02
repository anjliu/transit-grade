{{ config(unique_key='alert_cause_key') }}

with observed as (
    select distinct cause
    from {{ ref('stg_alert_hours') }}
    where cause is not null and cause <> ''
    {% if is_incremental() and var('incremental_hours', []) | length > 0 %}
        and {{ new_realtime_hours() }}
    {% endif %}
)

select
    {{ unknown_key() }} as alert_cause_key,
    'unknown' as cause,
    'Unknown' as cause_name

union all

select
    {{ surrogate_key(['cause']) }} as alert_cause_key,
    cause,
    cause as cause_name
from observed
