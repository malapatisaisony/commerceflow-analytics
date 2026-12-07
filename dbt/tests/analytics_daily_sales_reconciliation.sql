with dates as (

    select
        date_key,
        calendar_date

    from {{ ref('dim_date') }}

),

expected_orders as (

    select
        order_date_key,

        count(*) as total_orders,

        countif(is_purchase)
            as purchase_orders,

        countif(is_refunded)
            as refunded_orders,

        countif(is_cancelled)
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
            if(is_purchase, subtotal, 0)
        ) as purchased_merchandise_amount,

        sum(
            if(is_refunded, subtotal, 0)
        ) as refunded_merchandise_amount,

        sum(
            if(
                is_purchase and not is_refunded,
                subtotal,
                0
            )
        ) as net_purchased_merchandise,

        sum(
            if(is_purchase, order_total, 0)
        ) as purchased_order_amount

    from {{ ref('fact_orders') }}

    group by order_date_key

),

expected_payments as (

    select
        payment_date_key,

        count(*) as payment_transactions,

        countif(is_successful)
            as successful_transactions,

        countif(is_refund)
            as refund_transactions,

        sum(
            if(is_successful, transaction_amount, 0)
        ) as gross_collected_amount,

        sum(
            if(is_refund, -transaction_amount, 0)
        ) as refunded_amount,

        sum(
            if(
                is_successful or is_refund,
                transaction_amount,
                0
            )
        ) as net_collected_amount

    from {{ ref('fact_payments') }}

    group by payment_date_key

),

expected_base as (

    select
        d.date_key,
        d.calendar_date,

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

        coalesce(p.payment_transactions, 0)
            as payment_transactions,

        coalesce(p.successful_transactions, 0)
            as successful_transactions,

        coalesce(p.refund_transactions, 0)
            as refund_transactions,

        coalesce(p.gross_collected_amount, 0)
            as gross_collected_amount,

        coalesce(p.refunded_amount, 0)
            as refunded_amount,

        coalesce(p.net_collected_amount, 0)
            as net_collected_amount

    from dates as d

    left join expected_orders as o
        on d.date_key = o.order_date_key

    left join expected_payments as p
        on d.date_key = p.payment_date_key

),

expected as (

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

    from expected_base

),

actual as (

    select
        date_key,
        calendar_date,
        total_orders,
        purchase_orders,
        refunded_orders,
        cancelled_orders,
        pending_orders,
        ordering_customers,
        total_units_ordered,
        gross_merchandise_amount,
        total_discount_amount,
        net_merchandise_amount,
        purchased_merchandise_amount,
        refunded_merchandise_amount,
        net_purchased_merchandise,
        purchased_order_amount,
        payment_transactions,
        successful_transactions,
        refund_transactions,
        gross_collected_amount,
        refunded_amount,
        net_collected_amount,
        average_order_value,
        cancellation_rate,
        order_refund_rate,
        discount_rate

    from {{ ref('mart_daily_sales') }}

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