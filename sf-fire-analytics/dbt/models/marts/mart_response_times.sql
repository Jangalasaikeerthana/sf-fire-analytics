with base as (
    select
        d.year,
        d.month,
        d.month_year_label,
        d.is_weekend,
        ct.call_category,
        ct.call_type,
        l.neighborhood,
        l.supervisor_district,
        t.time_bucket,
        t.shift,
        f.response_time_secs,
        f.travel_time_secs,
        f.on_scene_time_secs,
        f.response_time_bucket
    from {{ ref('fact_incidents') }} f
    join {{ ref('dim_date') }}      d  on f.call_date_key  = d.date_key
    join {{ ref('dim_time') }}      t  on f.call_time_key  = t.time_key
    join {{ ref('dim_call_type') }} ct on f.call_type_key  = ct.call_type_key
    join {{ ref('dim_location') }}  l  on f.location_key   = l.location_key
    where f.response_time_secs between 0 and 86400   -- exclude bad data
)

select
    year,
    month,
    month_year_label,
    is_weekend,
    call_category,
    call_type,
    neighborhood,
    supervisor_district,
    time_bucket,
    shift,

    count(*)                                                                      as total_incidents,
    round(avg(response_time_secs)  / 60.0, 2)                                    as avg_response_min,
    round(avg(travel_time_secs)    / 60.0, 2)                                    as avg_travel_min,
    round(avg(on_scene_time_secs)  / 60.0, 2)                                    as avg_on_scene_min,

    round(percentile_cont(0.5) within group (order by response_time_secs) / 60.0, 2) as median_response_min,
    round(percentile_cont(0.9) within group (order by response_time_secs) / 60.0, 2) as p90_response_min,
    round(percentile_cont(0.95) within group (order by response_time_secs) / 60.0, 2) as p95_response_min,

    count(*) filter (where response_time_bucket = 'fast (<4 min)')                as fast_count,
    count(*) filter (where response_time_bucket = 'normal (4-8 min)')             as normal_count,
    count(*) filter (where response_time_bucket = 'slow (8-15 min)')              as slow_count,
    count(*) filter (where response_time_bucket = 'critical (>15 min)')           as critical_count

from base
group by 1,2,3,4,5,6,7,8,9,10
