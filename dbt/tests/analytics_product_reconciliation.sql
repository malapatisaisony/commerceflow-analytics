with products as (

    select *
    from {{ ref('dim_products') }}

),

expected_sales as (

    select
        product_id,

        -- Order measures

        count(*) as total_line_items,

        count(distinct order_id)
            as total_orders,

        count(
            distinct if(is_purchase, order_id, null)
        ) as purchase_orders,

        count(
            distinct if(is_refunded, order_id, null)
        ) as refunded_orders,

        count(
            distinct if(is_purchase, customer_id, null)
        ) as purchasing_customers,

        -- Quantity measures

        sum(quantity)
            as total_units_ordered,

        sum(
            if(is_purchase, quantity, 0)
        ) as purchased_units,

        sum(
            if(is_refunded, quantity, 0)
        ) as refunded_units,

        sum(
            if(
                is_purchase and not is_refunded,
                quantity,
                0
            )
        ) as net_purchased_units,

        -- Financial measures

        sum(quantity * unit_price)
            as gross_merchandise_amount,

        sum(discount_amount)
            as total_discount_amount,

        sum(quantity * unit_price - discount_amount)
            as net_merchandise_amount,

        sum(
            if(is_purchase, line_total, 0)
        ) as purchased_merchandise_amount,

        sum(
            if(is_refunded, line_total, 0)
        ) as refunded_merchandise_amount,

        sum(
            if(
                is_purchase and not is_refunded,
                line_total,
                0
            )
        ) as net_purchased_merchandise

    from {{ ref('fact_order_items') }}

    group by product_id

),

expected_base as (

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

    left join expected_sales as s
        on p.product_id = s.product_id

),

expected as (

    select
        *,

        -- Business KPIs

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

    from expected_base

),

actual as (

    select
        product_id,
        product_name,
        category,
        brand,
        current_unit_price,
        is_active,
        product_status,
        total_line_items,
        total_orders,
        purchase_orders,
        refunded_orders,
        purchasing_customers,
        total_units_ordered,
        purchased_units,
        refunded_units,
        net_purchased_units,
        gross_merchandise_amount,
        total_discount_amount,
        net_merchandise_amount,
        purchased_merchandise_amount,
        refunded_merchandise_amount,
        net_purchased_merchandise,
        average_selling_price,
        unit_refund_rate,
        merchandise_refund_rate,
        discount_rate,
        merchandise_sales_rank,
        unit_sales_rank,
        category_sales_rank

    from {{ ref('mart_product_performance') }}

),

missing_or_incorrect as (

    select * from expected

    except distinct

    select * from actual

),

unexpected_or_incorrect as (

    select * from actual

    except distinct

    select * from expected

)

select
    'missing_or_incorrect' as failure_type,
    *

from missing_or_incorrect

union all

select
    'unexpected_or_incorrect' as failure_type,
    *

from unexpected_or_incorrect