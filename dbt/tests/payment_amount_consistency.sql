with payment_validation as (

    select
        p.payment_id,
        p.order_id,
        p.payment_status,
        p.amount,
        o.order_total,

        case
            when p.payment_status = 'refunded'
                then -o.order_total
            else o.order_total
        end as expected_amount

    from {{ ref('stg_payments') }} as p

    left join {{ ref('stg_orders') }} as o
        on p.order_id = o.order_id

)

select *
from payment_validation

where amount is null
    or order_total is null
    or payment_status is null
    or amount is distinct from expected_amount