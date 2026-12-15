-- Rides, one row per ride, with the capacity of the start dock as the same day's dock feed observed it.
with capacity as (
    select _period, dock_id as dock_from, capacity as start_dock_capacity
    from (
        -- the Python pipeline sorts by observed_at and keeps the last: pandas sorts a missing time last
        select d.*, row_number() over (partition by _period, dock_id
                                       order by case when observed_at is null then 0 else 1 end, observed_at desc,
                                                _row desc) as latest
        from {{ ref('cleaned_dock_feed') }} d
    ) x
    where latest = 1
)
select
    r.ride_ref, r.bike_ref, r.dock_from, r.dock_to, r.started_at, r.minutes, r.fare_eur,
    r._period as ride_date,
    c.start_dock_capacity
from {{ ref('cleaned_rides') }} r
left join capacity c on c._period = r._period and c.dock_from = r.dock_from
