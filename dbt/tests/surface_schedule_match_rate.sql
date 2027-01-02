{{ config(enabled=false, severity='warn') }}
-- Warn when fewer than 95% of surface stop events match the schedule (usually a missing GTFS version).
select count(*) as events, count(scheduled_arrival_at) / count(*) as match_rate
from {{ ref('fct_stop_events') }}
where mode = 'surface'
having match_rate < 0.95
