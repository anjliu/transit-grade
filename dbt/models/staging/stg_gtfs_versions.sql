-- valid_from/valid_to stop overlapping schedule versions from both matching one service date.
with versions as (
    select
        gtfs_feed,
        gtfs_sha,
        feed_version,
        archived_at::timestamptz as archived_at,
        strptime(feed_start_date, '%Y%m%d')::date as start_date,
        strptime(feed_end_date, '%Y%m%d')::date as end_date
    from {{ gtfs('feed_info') }}
)

select
    *,
    start_date as valid_from,
    least(
        end_date,
        coalesce(
            lead(start_date) over (partition by gtfs_feed order by start_date, archived_at)
            - 1,
            end_date
        )
    ) as valid_to
from versions
