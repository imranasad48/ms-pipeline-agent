-- a ride whose start dock was observed on its day carries that dock's capacity
select t.*
from {{ ref('trips') }} t
where t.start_dock_capacity is null
  and exists (select 1 from {{ ref('cleaned_dock_feed') }} d where d._period = t.ride_date and d.dock_id = t.dock_from)
