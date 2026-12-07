with item_summary as (

    select
        order_id,

        count(*) as line_item_count,

        count(distinct product_id)
            as distinct_product_count,

        sum(quantity) as total_quantity,

        sum(gross_item_amount)
            as gross_item_amount,

        sum(discount_amount)
            as total_discount_amount,

        sum(line_total)
            as net_item_amount,

        sum(purchased_item_amount)
            as purchased_item_amount,

        sum(refunded_item_amount)
            as refunded_item_amount,

        sum(net_purchased_item_amount)
            as net_purchased_item_amount

    from {{ ref('fact_order_items') }}

    group by order_id

),

payment_summary as (

    select
        order_id,

        sum(transaction_count)
            as payment_transaction_count,

        sum(successful_transaction_count)
            as successful_payment_count,

        sum(refund_transaction_count)
            as refund_count,

        sum(failed_transaction_count)
            as failed_payment_count,

        sum(pending_transaction_count)
            as pending_payment_count,

        sum(gross_collected_amount)
            as gross_collected_amount,

        sum(refunded_amount)
            as refunded_amount,

        sum(net_collected_amount)
            as net_collected_amount

    from {{ ref('fact_payments') }}

    group by order_id

)

select
    o.order_id,

    o.net_item_amount
        as expected_merchandise_amount,

    i.net_item_amount
        as actual_merchandise_amount,

    o.net_collected_amount
        as expected_collected_amount,

    p.net_collected_amount
        as actual_collected_amount

from {{ ref('fact_orders') }} as o

left join item_summary as i
    on o.order_id = i.order_id

left join payment_summary as p
    on o.order_id = p.order_id

where i.order_id is null

    or p.order_id is null

    -- Merchandise reconciliation

    or o.line_item_count
        is distinct from i.line_item_count

    or o.distinct_product_count
        is distinct from i.distinct_product_count

    or o.total_quantity
        is distinct from i.total_quantity

    or o.gross_item_amount
        is distinct from i.gross_item_amount

    or o.total_discount_amount
        is distinct from i.total_discount_amount

    or o.net_item_amount
        is distinct from i.net_item_amount

    or o.subtotal
        is distinct from i.net_item_amount

    -- Purchased and refunded merchandise

    or i.purchased_item_amount
        is distinct from (
            case
                when o.is_purchase then o.subtotal
                else numeric '0.00'
            end
        )

    or i.refunded_item_amount
        is distinct from (
            case
                when o.is_refunded then o.subtotal
                else numeric '0.00'
            end
        )

    or i.net_purchased_item_amount
        is distinct from (
            i.purchased_item_amount
            - i.refunded_item_amount
        )

    -- Payment transaction reconciliation

    or o.payment_transaction_count
        is distinct from p.payment_transaction_count

    or o.successful_payment_count
        is distinct from p.successful_payment_count

    or o.refund_count
        is distinct from p.refund_count

    or o.failed_payment_count
        is distinct from p.failed_payment_count

    or o.pending_payment_count
        is distinct from p.pending_payment_count

    -- Payment financial reconciliation

    or o.gross_collected_amount
        is distinct from p.gross_collected_amount

    or o.refunded_amount
        is distinct from p.refunded_amount

    or o.net_collected_amount
        is distinct from p.net_collected_amount

    or p.net_collected_amount
        is distinct from (
            p.gross_collected_amount
            - p.refunded_amount
        )