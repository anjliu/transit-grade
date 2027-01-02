-- Many-to-many membership of alerts and routes.
with alert_routes as (
    select
        a.alert_id,
        a.description_text,
        unnest(a.route_ids) as route_id
    from {{ ref('stg_alerts') }} as a
)

select distinct
    al.alert_key,
    coalesce(surface.route_key, subway.route_key, {{ unknown_key() }}) as route_key
from alert_routes as ar
inner join {{ ref('fct_alert') }} as al
    on al.alert_id = ar.alert_id
    and al.description_text is not distinct from ar.description_text
left join {{ ref('dim_route') }} as surface
    on surface.mode = 'surface' and surface.route_id = ar.route_id
left join {{ ref('dim_route') }} as subway
    on subway.mode = 'subway' and subway.route_id = ar.route_id
where ar.route_id is not null and ar.route_id <> ''
