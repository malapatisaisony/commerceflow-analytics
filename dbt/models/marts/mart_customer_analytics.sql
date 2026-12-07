{{ config(materialized='table') }}

with customers as (

    select *
    from {{ ref('dim_customers') }}

),

analysis_date as (

    select
        max(calendar_date) as as_of_date

    from {{ ref('dim_date') }}

),

customer_orders as (

    select
        customer_id,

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

        -- Purchase timestamps

        min(
            case
                when is_purchase then order_date
            end
        ) as first_purchase_date,

        max(
            case
                when is_purchase then order_date
            end
        ) as last_purchase_date,

        -- Financial measures

        sum(
            case
                when is_purchase then order_total
                else numeric '0.00'
            end
        ) as purchased_order_amount,

        sum(
            case
                when is_purchase then subtotal
                else numeric '0.00'
            end
        ) as purchased_merchandise_amount,

        sum(
            case
                when is_purchase and not is_refunded
                    then subtotal
                else numeric '0.00'
            end
        ) as net_purchased_merchandise,

        sum(gross_collected_amount)
            as gross_collected_amount,

        sum(refunded_amount)
            as refunded_amount,

        sum(net_collected_amount)
            as net_collected_amount

    from {{ ref('fact_orders') }}

    group by customer_id

),

customer_sessions as (

    select
        customer_id,

        sum(session_count)
            as total_sessions,

        sum(event_count)
            as total_events,

        sum(cart_session_count)
            as cart_sessions,

        sum(checkout_session_count)
            as checkout_sessions,

        sum(converted_session_count)
            as converted_sessions,

        sum(abandoned_cart_session_count)
            as abandoned_cart_sessions,

        sum(abandoned_checkout_session_count)
            as abandoned_checkout_sessions,

        sum(session_duration_seconds)
            as total_session_duration_seconds,

        min(session_date)
            as first_session_date,

        max(session_date)
            as last_session_date

    from {{ ref('fact_sessions') }}

    group by customer_id

),

combined as (

    select
        c.customer_id,
        c.customer_name,
        c.signup_date,
        c.country,
        c.state,
        c.customer_segment,

        a.as_of_date,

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

        o.first_purchase_date,
        o.last_purchase_date,

        -- Financial metrics

        coalesce(o.purchased_order_amount, 0)
            as purchased_order_amount,

        coalesce(o.purchased_merchandise_amount, 0)
            as purchased_merchandise_amount,

        coalesce(o.net_purchased_merchandise, 0)
            as net_purchased_merchandise,

        coalesce(o.gross_collected_amount, 0)
            as gross_collected_amount,

        coalesce(o.refunded_amount, 0)
            as refunded_amount,

        coalesce(o.net_collected_amount, 0)
            as net_collected_amount,

        -- Engagement metrics

        coalesce(s.total_sessions, 0)
            as total_sessions,

        coalesce(s.total_events, 0)
            as total_events,

        coalesce(s.cart_sessions, 0)
            as cart_sessions,

        coalesce(s.checkout_sessions, 0)
            as checkout_sessions,

        coalesce(s.converted_sessions, 0)
            as converted_sessions,

        coalesce(s.abandoned_cart_sessions, 0)
            as abandoned_cart_sessions,

        coalesce(s.abandoned_checkout_sessions, 0)
            as abandoned_checkout_sessions,

        coalesce(s.total_session_duration_seconds, 0)
            as total_session_duration_seconds,

        s.first_session_date,
        s.last_session_date

    from customers as c

    cross join analysis_date as a

    left join customer_orders as o
        on c.customer_id = o.customer_id

    left join customer_sessions as s
        on c.customer_id = s.customer_id

),

final as (

    select
        *,

        -- Customer value

        net_collected_amount
            as historical_customer_value,

        round(
            safe_divide(
                purchased_order_amount,
                purchase_orders
            ),
            2
        ) as average_order_value,

        -- Customer lifecycle metrics

        date_diff(
            as_of_date,
            signup_date,
            day
        ) as customer_tenure_days,

        date_diff(
            as_of_date,
            last_purchase_date,
            day
        ) as days_since_last_purchase,

        date_diff(
            as_of_date,
            last_session_date,
            day
        ) as days_since_last_session,

        -- Engagement KPIs

        round(
            safe_divide(
                total_session_duration_seconds,
                total_sessions
            ),
            2
        ) as average_session_duration_seconds,

        round(
            100 * safe_divide(
                converted_sessions,
                total_sessions
            ),
            2
        ) as conversion_rate,

        round(
            100 * safe_divide(
                refunded_orders,
                purchase_orders
            ),
            2
        ) as order_refund_rate,

        -- Customer indicators

        purchase_orders > 0
            as is_purchasing_customer,

        purchase_orders > 1
            as is_repeat_customer,

        total_sessions > 0
            as is_engaged_customer,

        -- Behavioral customer classification

        case
            when purchase_orders = 0
                then 'Non-Purchasing Customer'

            when purchase_orders = 1
                then 'One-Time Customer'

            else 'Repeat Customer'

        end as purchase_behavior_segment,

        -- Customer value ranking

        dense_rank() over (
            order by net_collected_amount desc
        ) as customer_value_rank

    from combined

)

select *
from final