-- One row per UTC hour, trip and stop. fct_stop_events merges the hours.
select * from {{ realtime('stop_predictions') }}
