{{ config(materialized='table') }}

with orders as (

    select *
    from {{ ref('int_orders_enriched') }}

),

final as (

    select
        -- Primary and dimension keys

        order_id,
        customer_id,

        cast(
            format_date('%Y%m%d', order_date)
            as int64
        ) as order_date_key,

        -- Order information

        order_timestamp,
        order_date,
        order_status,
        shipping_country,
        shipping_state,

        -- Order financial measures

        subtotal,
        tax_amount,
        shipping_amount,
        order_total,

        -- Merchandise measures

        line_item_count,
        distinct_product_count,
        total_quantity,
        gross_item_amount,
        total_discount_amount,
        net_item_amount,

        -- Payment transaction measures

        payment_transaction_count,
        successful_payment_count,
        refund_count,
        pending_payment_count,
        failed_payment_count,

        -- Payment financial measures

        gross_collected_amount,
        refunded_amount,
        net_collected_amount,

        -- Payment timestamps

        first_payment_timestamp,
        latest_payment_timestamp,

        -- Business indicators

        is_purchase,
        is_refunded,
        is_cancelled,

        -- Additive order indicators

        1 as order_count,

        case
            when is_purchase then 1
            else 0
        end as purchase_order_count,

        case
            when is_refunded then 1
            else 0
        end as refunded_order_count,

        case
            when is_cancelled then 1
            else 0
        end as cancelled_order_count,

        updated_at

    from orders

)

select *
from final