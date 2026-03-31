with source as (
    select * from {{ source('raw', 'fire_incidents') }}
),

cleaned as (
    select
        incident_number,
        call_type,
        to_date(call_date, 'MM/DD/YYYY')                                         as call_date,
        to_timestamp(received_dttm,  'MM/DD/YYYY HH12:MI:SS AM')                 as received_at,
        to_timestamp(response_dttm,  'MM/DD/YYYY HH12:MI:SS AM')                 as response_at,
        to_timestamp(on_scene_dttm,  'MM/DD/YYYY HH12:MI:SS AM')                 as on_scene_at,
        to_timestamp(available_dttm, 'MM/DD/YYYY HH12:MI:SS AM')                 as available_at,

        -- derived metrics
        extract(epoch from (
            to_timestamp(response_dttm,  'MM/DD/YYYY HH12:MI:SS AM') -
            to_timestamp(received_dttm,  'MM/DD/YYYY HH12:MI:SS AM')
        ))                                                                        as response_time_secs,

        extract(epoch from (
            to_timestamp(on_scene_dttm,  'MM/DD/YYYY HH12:MI:SS AM') -
            to_timestamp(response_dttm,  'MM/DD/YYYY HH12:MI:SS AM')
        ))                                                                        as travel_time_secs,

        extract(epoch from (
            to_timestamp(available_dttm, 'MM/DD/YYYY HH12:MI:SS AM') -
            to_timestamp(on_scene_dttm,  'MM/DD/YYYY HH12:MI:SS AM')
        ))                                                                        as on_scene_time_secs,

        -- location fields
        coalesce(neighborhood_district, 'Unknown')                                as neighborhood_district,
        coalesce(supervisor_district, 'Unknown')                                  as supervisor_district,
        coalesce(zipcode_of_incident, 'Unknown')                                  as zipcode_of_incident,
        latitude,
        longitude,

        -- unit fields
        unit_id,
        unit_type,
        battalion,
        station_area,

        -- call classification
        final_priority,
        coalesce(final_call_type, call_type)                                      as final_call_type,
        coalesce(call_type_group, 'Other')                                        as call_type_group

    from source
    where incident_number is not null
      and received_dttm   is not null
      and call_date        is not null
)

select * from cleaned
