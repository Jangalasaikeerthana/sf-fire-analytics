with dates as (
    select distinct call_date from {{ ref('stg_fire_incidents') }}
)

select
    to_char(call_date, 'YYYYMMDD')::int          as date_key,
    call_date                                     as full_date,
    extract(year    from call_date)::int          as year,
    extract(month   from call_date)::int          as month,
    extract(quarter from call_date)::int          as quarter,
    extract(day     from call_date)::int          as day_of_month,
    extract(week    from call_date)::int          as week_of_year,
    trim(to_char(call_date, 'Day'))               as day_of_week,
    extract(dow from call_date)::int              as day_of_week_num,
    extract(dow from call_date) in (0, 6)         as is_weekend,
    to_char(call_date, 'Mon YYYY')                as month_year_label
from dates
order by date_key
