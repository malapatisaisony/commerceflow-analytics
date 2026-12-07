with customers as (

    select *
    from {{ ref('dim_customers') }}

),

analysis_date as (

    select
        max(calendar_date) as as_of_date

    from {{ ref('dim_date') }}

),

expected_orders as (

    select
        customer_id,

        -- Order counts

        count(*) as total_orders,

        countif(is_purchase)
            as purchase_orders,

        countif(is_refunded)
            as refunded_orders,

        countif(is_cancelled)
            as cancelled_orders,

        countif(order_status = 'pending')
            as pending_orders,

        -- Purchase dates

        min(
            if(is_purchase, order_date, null)
        ) as first_purchase_date,

        max(
            if(is_purchase, order_date, null)
        ) as last_purchase_date,

        -- Merchandise and order amounts

        sum(
            if(is_purchase, order_total, 0)
        ) as purchased_order_amount,

        sum(
            if(is_purchase, subtotal, 0)
        ) as purchased_merchandise_amount,

        sum(
            if(
                is_purchase and not is_refunded,
                subtotal,
                0
            )
        ) as net_purchased_merchandise

    from {{ ref('fact_orders') }}

    group by customer_id

),

expected_payments as (

    select
        customer_id,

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

    group by customer_id

),

expected_sessions as (

    select
        customer_id,

        count(*) as total_sessions,

        sum(event_count)
            as total_events,

        countif(has_add_to_cart)
            as cart_sessions,

        countif(has_checkout)
            as checkout_sessions,

        countif(has_purchase)
            as converted_sessions,

        countif(
            has_add_to_cart and not has_purchase
        ) as abandoned_cart_sessions,

        countif(
            has_checkout and not has_purchase
        ) as abandoned_checkout_sessions,

        sum(session_duration_seconds)
            as total_session_duration_seconds,

        min(session_date)
            as first_session_date,

        max(session_date)
            as last_session_date

    from {{ ref('fact_sessions') }}

    group by customer_id

),

expected_base as (

    select
        c.customer_id,
        c.customer_name,
        c.signup_date,
        c.country,
        c.state,
        c.customer_segment,

        a.as_of_date,

        -- Order measures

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

        -- Financial measures

        coalesce(o.purchased_order_amount, 0)
            as purchased_order_amount,

        coalesce(o.purchased_merchandise_amount, 0)
            as purchased_merchandise_amount,

        coalesce(o.net_purchased_merchandise, 0)
            as net_purchased_merchandise,

        coalesce(p.gross_collected_amount, 0)
            as gross_collected_amount,

        coalesce(p.refunded_amount, 0)
            as refunded_amount,

        coalesce(p.net_collected_amount, 0)
            as net_collected_amount,

        -- Engagement measures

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

    left join expected_orders as o
        on c.customer_id = o.customer_id

    left join expected_payments as p
        on c.customer_id = p.customer_id

    left join expected_sessions as s
        on c.customer_id = s.customer_id

),

expected as (

    select
        *,

        -- Historical customer value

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

        purchase_orders >= 2
            as is_repeat_customer,

        total_sessions > 0
            as is_engaged_customer,

        -- Behavioral segmentation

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

    from expected_base

),

actual as (

    select
        customer_id,
        customer_name,
        signup_date,
        country,
        state,
        customer_segment,
        as_of_date,
        total_orders,
        purchase_orders,
        refunded_orders,
        cancelled_orders,
        pending_orders,
        first_purchase_date,
        last_purchase_date,
        purchased_order_amount,
        purchased_merchandise_amount,
        net_purchased_merchandise,
        gross_collected_amount,
        refunded_amount,
        net_collected_amount,
        total_sessions,
        total_events,
        cart_sessions,
        checkout_sessions,
        converted_sessions,
        abandoned_cart_sessions,
        abandoned_checkout_sessions,
        total_session_duration_seconds,
        first_session_date,
        last_session_date,
        historical_customer_value,
        average_order_value,
        customer_tenure_days,
        days_since_last_purchase,
        days_since_last_session,
        average_session_duration_seconds,
        conversion_rate,
        order_refund_rate,
        is_purchasing_customer,
        is_repeat_customer,
        is_engaged_customer,
        purchase_behavior_segment,
        customer_value_rank

    from {{ ref('mart_customer_analytics') }}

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