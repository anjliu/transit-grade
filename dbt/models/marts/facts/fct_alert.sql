-- One row per alert identity. Route and stop membership lives on the bridge tables.
select
    {{ surrogate_key(['a.alert_id', 'a.description_text']) }} as alert_key,
    coalesce(fd.date_key, {{ unknown_key() }}) as first_seen_date_key,
    coalesce(ft.time_key, {{ unknown_key() }}) as first_seen_time_key,
    coalesce(ld.date_key, {{ unknown_key() }}) as last_seen_date_key,
    coalesce(lt.time_key, {{ unknown_key() }}) as last_seen_time_key,
    coalesce(c.alert_cause_key, {{ unknown_key() }}) as alert_cause_key,
    coalesce(e.alert_effect_key, {{ unknown_key() }}) as alert_effect_key,
    a.alert_id,
    a.description_text,
    a.header_text,
    a.first_seen_at,
    a.last_seen_at,
    date_diff('second', a.first_seen_at, a.last_seen_at) as duration_seconds
from {{ ref('stg_alerts') }} as a
left join {{ ref('dim_date') }} as fd
    on fd.date_key = {{ date_key('a.first_seen_at') }}
left join {{ ref('dim_time') }} as ft
    on ft.time_key = {{ time_key('a.first_seen_at') }}
left join {{ ref('dim_date') }} as ld
    on ld.date_key = {{ date_key('a.last_seen_at') }}
left join {{ ref('dim_time') }} as lt
    on lt.time_key = {{ time_key('a.last_seen_at') }}
left join {{ ref('dim_alert_cause') }} as c
    on c.cause = a.cause
left join {{ ref('dim_alert_effect') }} as e
    on e.effect = a.effect
