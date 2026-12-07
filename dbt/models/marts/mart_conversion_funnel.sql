{{ config(materialized='table') }}

with sessions as (

    select *
    from {{ ref('fact_sessions') }}

),

dates as (

    select *
    from {{ ref('dim_date') }}

),

funnel_summary as (

    select
        session_date_key,
        device_type,
        traffic_source,

        -- Session and engagement measures

        sum(session_count)
            as total_sessions,

        count(distinct customer_id)
            as unique_customers,

        sum(event_count)
            as total_events,

        sum(session_duration_seconds)
            as total_session_duration_seconds,

        -- Funnel stage measures

        sum(page_view_session_count)
            as page_view_sessions,

        sum(product_view_session_count)
            as product_view_sessions,

        sum(cart_session_count)
            as cart_sessions,

        sum(checkout_session_count)
            as checkout_sessions,

        sum(converted_session_count)
            as converted_sessions,

        -- Abandonment measures

        sum(abandoned_cart_session_count)
            as abandoned_cart_sessions,

        sum(abandoned_checkout_session_count)
            as abandoned_checkout_sessions

    from sessions

    group by
        session_date_key,
        device_type,
        traffic_source

),

combined as (

    select
        f.session_date_key,
        d.calendar_date as session_date,

        d.year,
        d.quarter,
        d.month_number,
        d.month_name,
        d.year_month,
        d.iso_year,
        d.iso_week,
        d.day_name,
        d.is_weekend,

        f.device_type,
        f.traffic_source,

        -- Engagement measures

        f.total_sessions,
        f.unique_customers,
        f.total_events,
        f.total_session_duration_seconds,

        -- Funnel stage measures

        f.page_view_sessions,
        f.product_view_sessions,
        f.cart_sessions,
        f.checkout_sessions,
        f.converted_sessions,

        -- Abandonment measures

        f.abandoned_cart_sessions,
        f.abandoned_checkout_sessions,

        f.total_sessions
            - f.converted_sessions
            as non_converted_sessions,

        -- Funnel stage drop-offs

        f.page_view_sessions
            - f.product_view_sessions
            as page_to_product_dropoff,

        f.product_view_sessions
            - f.cart_sessions
            as product_to_cart_dropoff,

        f.cart_sessions
            - f.checkout_sessions
            as cart_to_checkout_dropoff,

        f.checkout_sessions
            - f.converted_sessions
            as checkout_to_purchase_dropoff

    from funnel_summary as f

    left join dates as d
        on f.session_date_key = d.date_key

),

final as (

    select
        *,

        -- Overall conversion rate

        round(
            100 * safe_divide(
                converted_sessions,
                total_sessions
            ),
            2
        ) as conversion_rate,

        -- Funnel stage conversion rates

        round(
            100 * safe_divide(
                product_view_sessions,
                page_view_sessions
            ),
            2
        ) as page_to_product_rate,

        round(
            100 * safe_divide(
                cart_sessions,
                product_view_sessions
            ),
            2
        ) as product_to_cart_rate,

        round(
            100 * safe_divide(
                checkout_sessions,
                cart_sessions
            ),
            2
        ) as cart_to_checkout_rate,

        round(
            100 * safe_divide(
                converted_sessions,
                checkout_sessions
            ),
            2
        ) as checkout_completion_rate,

        -- Abandonment rates

        round(
            100 * safe_divide(
                abandoned_cart_sessions,
                cart_sessions
            ),
            2
        ) as cart_abandonment_rate,

        round(
            100 * safe_divide(
                abandoned_checkout_sessions,
                checkout_sessions
            ),
            2
        ) as checkout_abandonment_rate,

        -- Engagement KPIs

        round(
            safe_divide(
                total_events,
                total_sessions
            ),
            2
        ) as average_events_per_session,

        round(
            safe_divide(
                total_session_duration_seconds,
                total_sessions
            ),
            2
        ) as average_session_duration_seconds

    from combined

)

select *
from final