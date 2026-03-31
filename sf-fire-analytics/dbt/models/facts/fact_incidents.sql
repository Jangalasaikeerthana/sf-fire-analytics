with stg as (
    select * from {{ ref('stg_fire_incidents') }}
),

dim_loc as (
    select location_key, neighborhood, supervisor_district, zipcode
    from {{ ref('dim_location') }}
),

dim_ct as (
    select call_type_key, call_type, call_category
    from {{ ref('dim_call_type') }}
),

dim_u as (
    select unit_key, unit_id
    from {{ ref('dim_unit') }}
),

final as (
    select
        -- surrogate key for the fact row
        {{ dbt_utils.generate_surrogate_key([
            'stg.incident_number', 'stg.unit_id'
        ]) }}                                                           as incident_key,

        -- foreign keys
        to_char(stg.call_date, 'YYYYMMDD')::int                        as call_date_key,
        extract(hour from stg.received_at)::int                        as call_time_key,

        {{ dbt_utils.generate_surrogate_key([
            'stg.neighborhood_district',
            'stg.supervisor_district',
            'stg.zipcode_of_incident'
        ]) }}                                                           as location_key,

        {{ dbt_utils.generate_surrogate_key([
            'stg.final_call_type',
            'stg.call_type_group'
        ]) }}                                                           as call_type_key,

        {{ dbt_utils.generate_surrogate_key(['stg.unit_id']) }}         as unit_key,

        -- degenerate dimensions
        stg.incident_number,
        stg.final_priority,

        -- measures
        round(stg.response_time_secs::numeric, 2)                      as response_time_secs,
        round(stg.travel_time_secs::numeric, 2)                        as travel_time_secs,
        round(stg.on_scene_time_secs::numeric, 2)                      as on_scene_time_secs,

        -- response time classification (macro)
        {{ classify_response_time('stg.response_time_secs') }}         as response_time_bucket,

        -- timestamps
        stg.received_at,
        stg.response_at,
        stg.on_scene_at,
        stg.available_at

    from stg
    left join dim_loc on {{ dbt_utils.generate_surrogate_key([
        'stg.neighborhood_district',
        'stg.supervisor_district',
        'stg.zipcode_of_incident'
    ]) }} = dim_loc.location_key
    left join dim_ct on {{ dbt_utils.generate_surrogate_key([
        'stg.final_call_type', 'stg.call_type_group'
    ]) }} = dim_ct.call_type_key
    left join dim_u on {{ dbt_utils.generate_surrogate_key(['stg.unit_id']) }} = dim_u.unit_key

    where stg.received_at is not null
)

select * from final
