with orders as (

    select *
    from {{ ref('stg_orders') }}

),

order_items as (

    select *
    from {{ ref('int_order_items') }}

),

payments as (

    select *
    from {{ ref('int_order_payments') }}

),

enriched as (

    select
        o.order_id,
        o.customer_id,
        o.order_timestamp,
        date(o.order_timestamp) as order_date,
        o.order_status,
        o.shipping_country,
        o.shipping_state,

        -- Order financial information

        o.subtotal,
        o.tax_amount,
        o.shipping_amount,
        o.order_total,

        -- Order item metrics

        i.line_item_count,
        i.distinct_product_count,
        i.total_quantity,
        i.gross_item_amount,
        i.total_discount_amount,
        i.net_item_amount,

        -- Payment transaction metrics

        p.payment_transaction_count,
        p.successful_payment_count,
        p.refund_count,
        p.pending_payment_count,
        p.failed_payment_count,

        -- Payment financial information

        p.gross_collected_amount,
        p.refunded_amount,
        p.net_collected_amount,

        -- Payment timestamps

        p.first_payment_timestamp,
        p.latest_payment_timestamp,

        -- Business indicators

        o.order_status in (
            'paid',
            'shipped',
            'delivered',
            'refunded'
        ) as is_purchase,

        o.order_status = 'refunded'
            as is_refunded,

        o.order_status = 'cancelled'
            as is_cancelled,

        o.updated_at

    from orders as o

    left join order_items as i
        on o.order_id = i.order_id

    left join payments as p
        on o.order_id = p.order_id

)

select *
from enriched