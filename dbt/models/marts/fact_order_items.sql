{{ config(materialized='table') }}

with order_items as (

    select *
    from {{ ref('stg_order_items') }}

),

orders as (

    select *
    from {{ ref('stg_orders') }}

),

final as (

    select
        -- Primary and dimension keys

        i.order_item_id,
        i.order_id,
        i.product_id,
        o.customer_id,

        cast(
            format_date(
                '%Y%m%d',
                date(o.order_timestamp)
            ) as int64
        ) as order_date_key,

        -- Order information

        o.order_timestamp,
        date(o.order_timestamp) as order_date,
        o.order_status,

        -- Merchandise measures

        i.quantity,
        i.unit_price,

        i.quantity * i.unit_price
            as gross_item_amount,

        i.discount_amount,
        i.line_total,

        -- Additive measures

        1 as line_item_count,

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

        -- Purchased merchandise measures

        case
            when o.order_status in (
                'paid', 'shipped',
                'delivered', 'refunded'
            )
                then i.quantity
            else 0
        end as purchased_quantity,

        case
            when o.order_status in (
                'paid', 'shipped',
                'delivered', 'refunded'
            )
                then i.line_total
            else numeric '0.00'
        end as purchased_item_amount,

        -- Refunded merchandise amount

        case
            when o.order_status = 'refunded'
                then i.line_total
            else numeric '0.00'
        end as refunded_item_amount,

        -- Net purchased merchandise after refunds

        case
            when o.order_status in (
                'paid', 'shipped', 'delivered'
            )
                then i.line_total
            else numeric '0.00'
        end as net_purchased_item_amount

    from order_items as i

    left join orders as o
        on i.order_id = o.order_id

)

select *
from final