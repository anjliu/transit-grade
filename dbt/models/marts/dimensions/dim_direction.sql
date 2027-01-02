{{ config(unique_key='direction_key') }}

select * from (
    values
        ({{ unknown_key() }}, null::integer, 'Unknown'),
        (0, 0, 'Direction 0'),
        (1, 1, 'Direction 1')
) as t(direction_key, direction_id, direction_name)
