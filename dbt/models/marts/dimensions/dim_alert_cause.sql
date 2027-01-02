with observed as (
    select distinct cause
    from {{ ref('stg_alerts') }}
    where cause is not null and cause <> ''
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
