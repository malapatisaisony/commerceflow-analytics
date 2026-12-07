{{ config(materialized='table') }}

with products as (

    select *
    from {{ ref('dim_products') }}

),

product_sales as (

    select
        product_id,

        count(*) as total_line_items,

        count(distinct order_id)
            as total_orders,

        count(
            distinct case
                when is_purchase then order_id
            end
        ) as purchase_orders,

        count(
            distinct case
                when is_refunded then order_id
            end
        ) as refunded_orders,

        count(
            distinct case
                when is_purchase then customer_id
            end
        ) as purchasing_customers,

        -- Quantity measures

        sum(quantity)
            as total_units_ordered,

        sum(purchased_quantity)
            as purchased_units,

        sum(
            case
                when is_refunded then quantity
                else 0
            end
        ) as refunded_units,

        sum(
            case
                when is_purchase and not is_refunded
                    then quantity
                else 0
            end
        ) as net_purchased_units,

        -- Merchandise financial measures

        sum(gross_item_amount)
            as gross_merchandise_amount,

        sum(discount_amount)
            as total_discount_amount,

        sum(line_total)
            as net_merchandise_amount,

        sum(purchased_item_amount)
            as purchased_merchandise_amount,

        sum(refunded_item_amount)
            as refunded_merchandise_amount,

        sum(net_purchased_item_amount)
            as net_purchased_merchandise

    from {{ ref('fact_order_items') }}

    group by product_id

),

combined as (

    select
        p.product_id,
        p.product_name,
        p.category,
        p.brand,

        p.unit_price as current_unit_price,

        p.is_active,
        p.product_status,

        -- Order measures

        coalesce(s.total_line_items, 0)
            as total_line_items,

        coalesce(s.total_orders, 0)
            as total_orders,

        coalesce(s.purchase_orders, 0)
            as purchase_orders,

        coalesce(s.refunded_orders, 0)
            as refunded_orders,

        coalesce(s.purchasing_customers, 0)
            as purchasing_customers,

        -- Quantity measures

        coalesce(s.total_units_ordered, 0)
            as total_units_ordered,

        coalesce(s.purchased_units, 0)
            as purchased_units,

        coalesce(s.refunded_units, 0)
            as refunded_units,

        coalesce(s.net_purchased_units, 0)
            as net_purchased_units,

        -- Financial measures

        coalesce(s.gross_merchandise_amount, 0)
            as gross_merchandise_amount,

        coalesce(s.total_discount_amount, 0)
            as total_discount_amount,

        coalesce(s.net_merchandise_amount, 0)
            as net_merchandise_amount,

        coalesce(s.purchased_merchandise_amount, 0)
            as purchased_merchandise_amount,

        coalesce(s.refunded_merchandise_amount, 0)
            as refunded_merchandise_amount,

        coalesce(s.net_purchased_merchandise, 0)
            as net_purchased_merchandise

    from products as p

    left join product_sales as s
        on p.product_id = s.product_id

),

final as (

    select
        *,

        -- Product-level business KPIs

        round(
            safe_divide(
                purchased_merchandise_amount,
                purchased_units
            ),
            2
        ) as average_selling_price,

        round(
            100 * safe_divide(
                refunded_units,
                purchased_units
            ),
            2
        ) as unit_refund_rate,

        round(
            100 * safe_divide(
                refunded_merchandise_amount,
                purchased_merchandise_amount
            ),
            2
        ) as merchandise_refund_rate,

        round(
            100 * safe_divide(
                total_discount_amount,
                gross_merchandise_amount
            ),
            2
        ) as discount_rate,

        -- Product rankings

        dense_rank() over (
            order by net_purchased_merchandise desc
        ) as merchandise_sales_rank,

        dense_rank() over (
            order by net_purchased_units desc
        ) as unit_sales_rank,

        dense_rank() over (
            partition by category
            order by net_purchased_merchandise desc
        ) as category_sales_rank

    from combined

)

select *
from final