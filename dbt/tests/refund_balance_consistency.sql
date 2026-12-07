with payment_balances as (

    select
        order_id,

        sum(
            case
                when payment_status in (
                    'successful', 'refunded'
                )
                    then amount
                else numeric '0.00'
            end
        ) as net_payment_amount

    from {{ ref('stg_payments') }}

    group by order_id

),

refund_validation as (

    select
        o.order_id,
        o.order_total,
        p.net_payment_amount

    from {{ ref('stg_orders') }} as o

    left join payment_balances as p
        on o.order_id = p.order_id

    where o.order_status = 'refunded'

)

select *
from refund_validation

where net_payment_amount
    is distinct from numeric '0.00'