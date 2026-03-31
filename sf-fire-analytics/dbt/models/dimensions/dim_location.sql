with locations as (
    select
        neighborhood_district,
        supervisor_district,
        zipcode_of_incident,
        avg(latitude)  as latitude,
        avg(longitude) as longitude,
        count(*)       as incident_count
    from {{ ref('stg_fire_incidents') }}
    group by 1, 2, 3
)

select
    {{ dbt_utils.generate_surrogate_key([
        'neighborhood_district',
        'supervisor_district',
        'zipcode_of_incident'
    ]) }}                      as location_key,
    neighborhood_district      as neighborhood,
    supervisor_district,
    zipcode_of_incident        as zipcode,
    'San Francisco'            as city,
    'CA'                       as state,
    round(latitude::numeric, 6)  as latitude,
    round(longitude::numeric, 6) as longitude,
    incident_count
from locations
