{{ config(materialized='table') }}

with source_dates as (

    select signup_date as calendar_date
    from {{ ref('stg_customers') }}

    union all

    select date(created_at) as calendar_date
    from {{ ref('stg_products') }}

    union all

    select date(order_timestamp) as calendar_date
    from {{ ref('stg_orders') }}

    union all

    select date(payment_timestamp) as calendar_date
    from {{ ref('stg_payments') }}

    union all

    select date(event_timestamp) as calendar_date
    from {{ ref('stg_events') }}

),

date_bounds as (

    select
        min(calendar_date) as start_date,
        max(calendar_date) as end_date

    from source_dates

),

date_spine as (

    select calendar_date

    from date_bounds,

    unnest(
        generate_date_array(
            start_date,
            end_date,
            interval 1 day
        )
    ) as calendar_date

),

final as (

    select
        cast(
            format_date('%Y%m%d', calendar_date)
            as int64
        ) as date_key,

        calendar_date,

        extract(year from calendar_date)
            as year,

        extract(quarter from calendar_date)
            as quarter,

        extract(month from calendar_date)
            as month_number,

        format_date('%B', calendar_date)
            as month_name,

        format_date('%Y-%m', calendar_date)
            as year_month,

        extract(isoyear from calendar_date)
            as iso_year,

        extract(isoweek from calendar_date)
            as iso_week,

        extract(day from calendar_date)
            as day_of_month,

        extract(dayofweek from calendar_date)
            as day_of_week,

        format_date('%A', calendar_date)
            as day_name,

        date_trunc(calendar_date, week(monday))
            as week_start_date,

        date_trunc(calendar_date, month)
            as month_start_date,

        date_trunc(calendar_date, quarter)
            as quarter_start_date,

        extract(dayofweek from calendar_date)
            in (1, 7) as is_weekend

    from date_spine

)

select *
from final