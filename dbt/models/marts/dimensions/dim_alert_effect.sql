{{ config(unique_key='alert_effect_key') }}

with observed as (
    select distinct effect
    from {{ ref('stg_alert_hours') }}
    where effect is not null and effect <> ''
    {% if is_incremental() and var('incremental_hours', []) | length > 0 %}
        and {{ new_realtime_hours() }}
    {% endif %}
)

select
    {{ unknown_key() }} as alert_effect_key,
    'unknown' as effect,
    'Unknown' as effect_name

union all

select
    {{ surrogate_key(['effect']) }} as alert_effect_key,
    effect,
    effect as effect_name
from observed
