{{ config(enabled=false) }}
-- One row per UTC hour, trip and stop. Disabled until prediction facts are needed.
select * from {{ realtime('stop_predictions') }}
