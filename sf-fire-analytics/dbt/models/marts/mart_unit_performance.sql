select
    d.year,
    d.month,
    u.unit_id,
    u.unit_type,
    u.unit_category,
    u.station_area,
    u.battalion,

    count(*)                                                             as total_dispatches,
    round(avg(f.response_time_secs)  / 60.0, 2)                        as avg_response_min,
    round(avg(f.on_scene_time_secs)  / 60.0, 2)                        as avg_on_scene_min,
    round(avg(f.travel_time_secs)    / 60.0, 2)                        as avg_travel_min,

    round(percentile_cont(0.9) within group
        (order by f.response_time_secs) / 60.0, 2)                     as p90_response_min,

    count(*) filter (where f.response_time_bucket = 'critical (>15 min)') as critical_dispatches,
    round(
        100.0 * count(*) filter (where f.response_time_bucket = 'critical (>15 min)')
        / nullif(count(*), 0)
    , 1)                                                                as pct_critical

from {{ ref('fact_incidents') }} f
join {{ ref('dim_date') }}  d on f.call_date_key = d.date_key
join {{ ref('dim_unit') }}  u on f.unit_key      = u.unit_key
where f.response_time_secs between 0 and 86400
group by 1,2,3,4,5,6,7
