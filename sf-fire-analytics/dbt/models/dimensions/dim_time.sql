with times as (
    select distinct
        date_trunc('hour', received_at) as call_hour
    from {{ ref('stg_fire_incidents') }}
    where received_at is not null
)

select
    to_char(call_hour, 'HH24')::int                     as time_key,
    call_hour::time                                      as call_time,
    extract(hour from call_hour)::int                   as hour,
    case
        when extract(hour from call_hour) between  0 and  5 then 'overnight (12am–6am)'
        when extract(hour from call_hour) between  6 and 11 then 'morning (6am–12pm)'
        when extract(hour from call_hour) between 12 and 17 then 'afternoon (12pm–6pm)'
        else                                                      'evening (6pm–12am)'
    end                                                  as time_bucket,
    case
        when extract(hour from call_hour) between  8 and 15 then 'day shift'
        when extract(hour from call_hour) between 16 and 23 then 'evening shift'
        else                                                      'night shift'
    end                                                  as shift
from times
order by time_key
