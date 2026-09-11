with date_bounds as (

    select
        min(order_date) as min_date,
        max(order_date) as max_date

    from {{ ref('int_sales_enriched') }}

),

date_spine as (

    select
        dateadd(
            day,
            seq4(),
            min_date
        ) as date_day

    from date_bounds,
         table(generator(rowcount => 5000))

),

filtered as (

    select date_day

    from date_spine
    cross join date_bounds

    where date_day <= max_date

)

select
    to_number(to_char(date_day, 'YYYYMMDD')) as date_key,

    date_day as date,

    day(date_day) as day,
    dayofweek(date_day) as day_of_week,
    dayname(date_day) as day_name,

    weekofyear(date_day) as week_of_year,

    month(date_day) as month,
    monthname(date_day) as month_name,

    quarter(date_day) as quarter,
    year(date_day) as year,

    case
        when dayofweekiso(date_day) in (6, 7)
        then true
        else false
    end as is_weekend

from filtered