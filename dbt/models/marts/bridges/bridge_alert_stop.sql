-- Many-to-many membership of alerts and stops.
with alert_stops as (
    select
        a.alert_id,
        a.description_text,
        unnest(a.stop_ids) as stop_id
    from {{ ref('stg_alerts') }} as a
)

select distinct
    al.alert_key,
    coalesce(surface.stop_key, subway.stop_key, {{ unknown_key() }}) as stop_key
from alert_stops as ar
inner join {{ ref('fct_alert') }} as al
    on al.alert_id = ar.alert_id
    and al.description_text is not distinct from ar.description_text
left join {{ ref('dim_stop') }} as surface
    on surface.mode = 'surface' and surface.stop_id = ar.stop_id
left join {{ ref('dim_stop') }} as subway
    on subway.mode = 'subway' and subway.stop_id = ar.stop_id
where ar.stop_id is not null and ar.stop_id <> ''
