with units as (
    select distinct
        unit_id,
        unit_type,
        station_area,
        battalion
    from {{ ref('stg_fire_incidents') }}
    where unit_id is not null
)

select
    {{ dbt_utils.generate_surrogate_key(['unit_id']) }} as unit_key,
    unit_id,
    coalesce(unit_type, 'Unknown')                      as unit_type,
    case
        when unit_type ilike '%engine%'    then 'Engine'
        when unit_type ilike '%truck%'     then 'Truck'
        when unit_type ilike '%medic%'
          or unit_type ilike '%rescue%'   then 'Medical'
        when unit_type ilike '%battalion%' then 'Command'
        else                                   'Support'
    end                                                 as unit_category,
    station_area,
    battalion
from units
