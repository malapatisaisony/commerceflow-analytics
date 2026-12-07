with payment_validation as (

    select
        p.payment_id,
        p.order_id,
        p.payment_status,
        p.payment_timestamp,
        o.order_timestamp

    from {{ ref('stg_payments') }} as p

    left join {{ ref('stg_orders') }} as o
        on p.order_id = o.order_id

)

select *
from payment_validation

where payment_timestamp is null
    or order_timestamp is null
    or payment_status is null

    or payment_timestamp < order_timestamp

    or (
        payment_status = 'refunded'
        and payment_timestamp <= order_timestamp
    )