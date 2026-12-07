{{ config(materialized='table') }}

with payments as (

    select *
    from {{ ref('stg_payments') }}

),

orders as (

    select *
    from {{ ref('stg_orders') }}

),

final as (

    select
        -- Primary and dimension keys

        p.payment_id,
        p.order_id,
        o.customer_id,

        cast(
            format_date(
                '%Y%m%d',
                date(p.payment_timestamp)
            ) as int64
        ) as payment_date_key,

        -- Payment information

        p.payment_timestamp,
        date(p.payment_timestamp) as payment_date,
        p.payment_method,
        p.payment_status,

        -- Original transaction amount

        p.amount as transaction_amount,

        -- Financial measures

        case
            when p.payment_status = 'successful'
                then p.amount
            else numeric '0.00'
        end as gross_collected_amount,

        case
            when p.payment_status = 'refunded'
                then -p.amount
            else numeric '0.00'
        end as refunded_amount,

        case
            when p.payment_status in (
                'successful', 'refunded'
            )
                then p.amount
            else numeric '0.00'
        end as net_collected_amount,

        -- Business indicators

        p.payment_status = 'successful'
            as is_successful,

        p.payment_status = 'refunded'
            as is_refund,

        p.payment_status = 'failed'
            as is_failed,

        p.payment_status = 'pending'
            as is_pending,

        -- Additive transaction measures

        1 as transaction_count,

        case
            when p.payment_status = 'successful'
                then 1
            else 0
        end as successful_transaction_count,

        case
            when p.payment_status = 'refunded'
                then 1
            else 0
        end as refund_transaction_count,

        case
            when p.payment_status = 'failed'
                then 1
            else 0
        end as failed_transaction_count,

        case
            when p.payment_status = 'pending'
                then 1
            else 0
        end as pending_transaction_count

    from payments as p

    left join orders as o
        on p.order_id = o.order_id

)

select *
from final