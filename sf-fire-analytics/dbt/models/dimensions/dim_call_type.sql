with call_types as (
    select distinct
        final_call_type,
        call_type_group,
        final_priority
    from {{ ref('stg_fire_incidents') }}
)

select
    {{ dbt_utils.generate_surrogate_key([
        'final_call_type',
        'call_type_group'
    ]) }}                                              as call_type_key,
    final_call_type                                    as call_type,
    call_type_group,
    case
        when call_type_group ilike '%fire%'        then 'Fire'
        when call_type_group ilike '%medical%'     then 'Medical'
        when call_type_group ilike '%alarm%'       then 'Alarm'
        when call_type_group ilike '%hazmat%'      then 'Hazmat'
        when call_type_group ilike '%traffic%'     then 'Traffic'
        else                                            'Other'
    end                                                as call_category,
    case final_priority
        when '3' then 'high'
        when '2' then 'medium'
        when '1' then 'low'
        else          'unknown'
    end                                                as priority_level
from call_types
