with payment_summary as (

    select
        order_id,
        count(*) as payment_count,

        countif(
            payment_status = 'pending'
        ) as pending_count,

        countif(
            payment_status = 'failed'
        ) as failed_count,

        countif(
            payment_status = 'successful'
        ) as successful_count,

        countif(
            payment_status = 'refunded'
        ) as refunded_count

    from {{ ref('stg_payments') }}

    group by order_id

),

order_payments as (

    select
        o.order_id,
        o.order_status,

        coalesce(p.payment_count, 0)
            as payment_count,

        coalesce(p.pending_count, 0)
            as pending_count,

        coalesce(p.failed_count, 0)
            as failed_count,

        coalesce(p.successful_count, 0)
            as successful_count,

        coalesce(p.refunded_count, 0)
            as refunded_count

    from {{ ref('stg_orders') }} as o

    left join payment_summary as p
        on o.order_id = p.order_id

),

validation as (

    select
        *,

        case

            when order_status = 'pending' then
                payment_count = 1
                and pending_count = 1

            when order_status = 'cancelled' then
                payment_count = 1
                and failed_count = 1

            when order_status in (
                'paid', 'shipped', 'delivered'
            ) then
                payment_count = 1
                and successful_count = 1

            when order_status = 'refunded' then
                payment_count = 2
                and successful_count = 1
                and refunded_count = 1

            else false

        end as is_valid

    from order_payments

)

select *
from validation
where not is_valid