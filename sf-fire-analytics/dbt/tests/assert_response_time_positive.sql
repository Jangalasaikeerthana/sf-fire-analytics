select *
from {{ ref('fact_incidents') }}
where response_time_secs < 0
   or response_time_secs > 86400
