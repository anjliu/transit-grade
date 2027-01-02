with observed as (
    select distinct effect
    from {{ ref('stg_alerts') }}
    where effect is not null and effect <> ''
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
