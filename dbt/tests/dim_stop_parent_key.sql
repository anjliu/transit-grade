-- Parent station keys must resolve, including the unknown member -1.
select s.stop_key, s.parent_stop_key
from {{ ref('dim_stop') }} as s
left join {{ ref('dim_stop') }} as p on p.stop_key = s.parent_stop_key
where p.stop_key is null
