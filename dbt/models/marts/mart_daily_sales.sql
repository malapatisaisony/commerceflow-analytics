{{ config(materialized='table') }}

with dates as (

    select *
    from {{ ref('dim_date') }}

),

daily_orders as (

    select
        order_date_key,

        sum(order_count)
            as total_orders,

        sum(purchase_order_count)
            as purchase_orders,

        sum(refunded_order_count)
            as refunded_orders,

        sum(cancelled_order_count)
            as cancelled_orders,

        countif(order_status = 'pending')
            as pending_orders,

        count(distinct customer_id)
            as ordering_customers,

        sum(total_quantity)
            as total_units_ordered,

        sum(gross_item_amount)
            as gross_merchandise_amount,

        sum(total_discount_amount)
            as total_discount_amount,

        sum(net_item_amount)
            as net_merchandise_amount,

        sum(
            case
                when is_purchase then subtotal
                else numeric '0.00'
            end
        ) as purchased_merchandise_amount,

        sum(
            case
                when is_refunded then subtotal
                else numeric '0.00'
            end
        ) as refunded_merchandise_amount,

        sum(
            case
                when is_purchase and not is_refunded
                    then subtotal
                else numeric '0.00'
            end
        ) as net_purchased_merchandise,

        sum(
            case
                when is_purchase then order_total
                else numeric '0.00'
            end
        ) as purchased_order_amount

    from {{ ref('fact_orders') }}

    group by order_date_key

),

daily_payments as (

    select
        payment_date_key,

        sum(transaction_count)
            as payment_transactions,

        sum(successful_transaction_count)
            as successful_transactions,

        sum(refund_transaction_count)
            as refund_transactions,

        sum(gross_collected_amount)
            as gross_collected_amount,

        sum(refunded_amount)
            as refunded_amount,

        sum(net_collected_amount)
            as net_collected_amount

    from {{ ref('fact_payments') }}

    group by payment_date_key

),

combined as (

    select
        d.date_key,
        d.calendar_date,
        d.year,
        d.quarter,
        d.month_number,
        d.month_name,
        d.year_month,
        d.iso_year,
        d.iso_week,
        d.day_name,
        d.is_weekend,

        -- Order metrics

        coalesce(o.total_orders, 0)
            as total_orders,

        coalesce(o.purchase_orders, 0)
            as purchase_orders,

        coalesce(o.refunded_orders, 0)
            as refunded_orders,

        coalesce(o.cancelled_orders, 0)
            as cancelled_orders,

        coalesce(o.pending_orders, 0)
            as pending_orders,

        coalesce(o.ordering_customers, 0)
            as ordering_customers,

        coalesce(o.total_units_ordered, 0)
            as total_units_ordered,

        -- Merchandise financial metrics

        coalesce(o.gross_merchandise_amount, 0)
            as gross_merchandise_amount,

        coalesce(o.total_discount_amount, 0)
            as total_discount_amount,

        coalesce(o.net_merchandise_amount, 0)
            as net_merchandise_amount,

        coalesce(o.purchased_merchandise_amount, 0)
            as purchased_merchandise_amount,

        coalesce(o.refunded_merchandise_amount, 0)
            as refunded_merchandise_amount,

        coalesce(o.net_purchased_merchandise, 0)
            as net_purchased_merchandise,

        coalesce(o.purchased_order_amount, 0)
            as purchased_order_amount,

        -- Payment transaction metrics

        coalesce(p.payment_transactions, 0)
            as payment_transactions,

        coalesce(p.successful_transactions, 0)
            as successful_transactions,

        coalesce(p.refund_transactions, 0)
            as refund_transactions,

        -- Cash collection metrics

        coalesce(p.gross_collected_amount, 0)
            as gross_collected_amount,

        coalesce(p.refunded_amount, 0)
            as refunded_amount,

        coalesce(p.net_collected_amount, 0)
            as net_collected_amount

    from dates as d

    left join daily_orders as o
        on d.date_key = o.order_date_key

    left join daily_payments as p
        on d.date_key = p.payment_date_key

),

final as (

    select
        *,

        round(
            safe_divide(
                purchased_order_amount,
                purchase_orders
            ),
            2
        ) as average_order_value,

        round(
            100 * safe_divide(
                cancelled_orders,
                total_orders
            ),
            2
        ) as cancellation_rate,

        round(
            100 * safe_divide(
                refunded_orders,
                purchase_orders
            ),
            2
        ) as order_refund_rate,

        round(
            100 * safe_divide(
                total_discount_amount,
                gross_merchandise_amount
            ),
            2
        ) as discount_rate

    from combined

)

select *
from final