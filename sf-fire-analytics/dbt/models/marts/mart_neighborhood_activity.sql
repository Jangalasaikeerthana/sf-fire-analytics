select
    d.year,
    d.month,
    l.neighborhood,
    l.supervisor_district,
    l.zipcode,
    l.latitude,
    l.longitude,

    count(*)                                                             as total_incidents,
    count(distinct f.incident_number)                                   as unique_incidents,

    count(*) filter (where ct.call_category = 'Fire')                  as fire_incidents,
    count(*) filter (where ct.call_category = 'Medical')               as medical_incidents,
    count(*) filter (where ct.call_category = 'Alarm')                 as alarm_incidents,
    count(*) filter (where ct.call_category = 'Hazmat')                as hazmat_incidents,

    count(*) filter (where f.final_priority = '3')                     as high_priority_incidents,
    count(*) filter (where d.is_weekend)                               as weekend_incidents,

    round(avg(f.response_time_secs) / 60.0, 2)                        as avg_response_min

from {{ ref('fact_incidents') }} f
join {{ ref('dim_date') }}      d  on f.call_date_key = d.date_key
join {{ ref('dim_location') }}  l  on f.location_key  = l.location_key
join {{ ref('dim_call_type') }} ct on f.call_type_key = ct.call_type_key
where f.response_time_secs between 0 and 86400
group by 1,2,3,4,5,6,7
