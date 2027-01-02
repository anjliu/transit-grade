{{ config(unique_key='mode_key') }}

select * from (
    values
        ({{ unknown_key() }}, 'unknown', 'Unknown'),
        (1, 'surface', 'Surface'),
        (2, 'subway', 'Subway')
) as t(mode_key, mode, mode_name)
