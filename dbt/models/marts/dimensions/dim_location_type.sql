{{ config(unique_key='location_type_key') }}

select * from (
    values
        ({{ unknown_key() }}, null::integer, 'Unknown'),
        (0, 0, 'Stop or platform'),
        (1, 1, 'Station'),
        (2, 2, 'Entrance or exit'),
        (3, 3, 'Generic node'),
        (4, 4, 'Boarding area')
) as t(location_type_key, location_type, location_type_name)
