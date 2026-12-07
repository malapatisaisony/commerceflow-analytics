with customer_validation as (

    select
        'dim_customers' as model_name,

        coalesce(
            s.customer_id,
            d.customer_id
        ) as record_id,

        case
            when s.customer_id is null
                then 'unexpected_customer'
            when d.customer_id is null
                then 'missing_customer'
        end as failure_reason

    from {{ ref('stg_customers') }} as s

    full outer join {{ ref('dim_customers') }} as d
        on s.customer_id = d.customer_id

    where s.customer_id is null
        or d.customer_id is null

),

product_validation as (

    select
        'dim_products' as model_name,

        coalesce(
            s.product_id,
            d.product_id
        ) as record_id,

        case
            when s.product_id is null
                then 'unexpected_product'
            when d.product_id is null
                then 'missing_product'
        end as failure_reason

    from {{ ref('stg_products') }} as s

    full outer join {{ ref('dim_products') }} as d
        on s.product_id = d.product_id

    where s.product_id is null
        or d.product_id is null

),

source_dates as (

    select signup_date as calendar_date
    from {{ ref('stg_customers') }}

    union all

    select date(created_at)
    from {{ ref('stg_products') }}

    union all

    select date(order_timestamp)
    from {{ ref('stg_orders') }}

    union all

    select date(payment_timestamp)
    from {{ ref('stg_payments') }}

    union all

    select date(event_timestamp)
    from {{ ref('stg_events') }}

),

date_bounds as (

    select
        min(calendar_date) as start_date,
        max(calendar_date) as end_date

    from source_dates

),

expected_dates as (

    select calendar_date

    from date_bounds

    cross join unnest(
        generate_date_array(
            start_date,
            end_date,
            interval 1 day
        )
    ) as calendar_date

),

date_validation as (

    select
        'dim_date' as model_name,

        cast(
            coalesce(
                e.calendar_date,
                d.calendar_date
            ) as string
        ) as record_id,

        case
            when e.calendar_date is null
                then 'unexpected_date'

            when d.calendar_date is null
                then 'missing_date'

            else 'incorrect_date_key'

        end as failure_reason

    from expected_dates as e

    full outer join {{ ref('dim_date') }} as d
        on e.calendar_date = d.calendar_date

    where e.calendar_date is null

        or d.calendar_date is null

        or d.date_key is distinct from cast(
            format_date('%Y%m%d', e.calendar_date)
            as int64
        )

)

select *
from customer_validation

union all

select *
from product_validation

union all

select *
from date_validation