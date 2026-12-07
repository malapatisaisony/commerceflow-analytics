with expected_items as (

    select
        order_id,
        count(*) as line_item_count,
        sum(quantity) as total_quantity,
        sum(quantity * unit_price) as gross_item_amount,
        sum(discount_amount) as total_discount_amount,
        sum(line_total) as net_item_amount

    from {{ ref('stg_order_items') }}

    group by order_id

),

expected_payments as (

    select
        order_id,
        count(*) as payment_transaction_count,

        sum(
            case
                when payment_status = 'successful'
                    then amount
                else numeric '0.00'
            end
        ) as gross_collected_amount,

        sum(
            case
                when payment_status = 'refunded'
                    then -amount
                else numeric '0.00'
            end
        ) as refunded_amount,

        sum(
            case
                when payment_status in (
                    'successful', 'refunded'
                )
                    then amount
                else numeric '0.00'
            end
        ) as net_collected_amount

    from {{ ref('stg_payments') }}

    group by order_id

),

validation as (

    select
        o.order_id,

        e.order_id as enriched_order_id,

        i.order_id as item_order_id,

        p.order_id as payment_order_id,

        e.line_item_count
            is distinct from i.line_item_count
            as line_item_mismatch,

        e.total_quantity
            is distinct from i.total_quantity
            as quantity_mismatch,

        e.gross_item_amount
            is distinct from i.gross_item_amount
            as gross_item_mismatch,

        e.total_discount_amount
            is distinct from i.total_discount_amount
            as discount_mismatch,

        e.net_item_amount
            is distinct from i.net_item_amount
            as net_item_mismatch,

        e.subtotal
            is distinct from o.subtotal
            as subtotal_mismatch,

        e.order_total
            is distinct from o.order_total
            as order_total_mismatch,

        e.net_item_amount
            is distinct from o.subtotal
            as merchandise_mismatch,

        e.payment_transaction_count
            is distinct from p.payment_transaction_count
            as transaction_count_mismatch,

        e.gross_collected_amount
            is distinct from p.gross_collected_amount
            as gross_payment_mismatch,

        e.refunded_amount
            is distinct from p.refunded_amount
            as refund_mismatch,

        e.net_collected_amount
            is distinct from p.net_collected_amount
            as net_payment_mismatch

    from {{ ref('stg_orders') }} as o

    left join expected_items as i
        on o.order_id = i.order_id

    left join expected_payments as p
        on o.order_id = p.order_id

    left join {{ ref('int_orders_enriched') }} as e
        on o.order_id = e.order_id

)

select *
from validation

where enriched_order_id is null
    or item_order_id is null
    or payment_order_id is null
    or line_item_mismatch
    or quantity_mismatch
    or gross_item_mismatch
    or discount_mismatch
    or net_item_mismatch
    or subtotal_mismatch
    or order_total_mismatch
    or merchandise_mismatch
    or transaction_count_mismatch
    or gross_payment_mismatch
    or refund_mismatch
    or net_payment_mismatch