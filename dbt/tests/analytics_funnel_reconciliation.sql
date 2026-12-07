with dates as (

    select *
    from {{ ref('dim_date') }}

),

expected_sessions as (

    select
        session_date_key,
        device_type,
        traffic_source,

        -- Session and engagement measures

        count(*) as total_sessions,

        count(distinct customer_id)
            as unique_customers,

        sum(event_count)
            as total_events,

        sum(
            timestamp_diff(
                session_end_timestamp,
                session_start_timestamp,
                second
            )
        ) as total_session_duration_seconds,

        -- Funnel stage measures

        countif(page_view_count > 0)
            as page_view_sessions,

        countif(product_view_count > 0)
            as product_view_sessions,

        countif(add_to_cart_count > 0)
            as cart_sessions,

        countif(checkout_count > 0)
            as checkout_sessions,

        countif(purchase_count > 0)
            as converted_sessions,

        -- Abandonment measures

        countif(
            add_to_cart_count > 0
            and purchase_count = 0
        ) as abandoned_cart_sessions,

        countif(
            checkout_count > 0
            and purchase_count = 0
        ) as abandoned_checkout_sessions

    from {{ ref('fact_sessions') }}

    group by
        session_date_key,
        device_type,
        traffic_source

),

expected_base as (

    select
        s.session_date_key,
        d.calendar_date as session_date,

        -- Calendar attributes

        d.year,
        d.quarter,
        d.month_number,
        d.month_name,
        d.year_month,
        d.iso_year,
        d.iso_week,
        d.day_name,
        d.is_weekend,

        s.device_type,
        s.traffic_source,

        -- Engagement measures

        s.total_sessions,
        s.unique_customers,
        s.total_events,
        s.total_session_duration_seconds,

        -- Funnel stage measures

        s.page_view_sessions,
        s.product_view_sessions,
        s.cart_sessions,
        s.checkout_sessions,
        s.converted_sessions,

        -- Abandonment measures

        s.abandoned_cart_sessions,
        s.abandoned_checkout_sessions,

        s.total_sessions
            - s.converted_sessions
            as non_converted_sessions,

        -- Stage drop-offs

        s.page_view_sessions
            - s.product_view_sessions
            as page_to_product_dropoff,

        s.product_view_sessions
            - s.cart_sessions
            as product_to_cart_dropoff,

        s.cart_sessions
            - s.checkout_sessions
            as cart_to_checkout_dropoff,

        s.checkout_sessions
            - s.converted_sessions
            as checkout_to_purchase_dropoff

    from expected_sessions as s

    left join dates as d
        on s.session_date_key = d.date_key

),

expected as (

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

    from expected_base

),

actual as (

    select
        session_date_key,
        session_date,
        year,
        quarter,
        month_number,
        month_name,
        year_month,
        iso_year,
        iso_week,
        day_name,
        is_weekend,
        device_type,
        traffic_source,
        total_sessions,
        unique_customers,
        total_events,
        total_session_duration_seconds,
        page_view_sessions,
        product_view_sessions,
        cart_sessions,
        checkout_sessions,
        converted_sessions,
        abandoned_cart_sessions,
        abandoned_checkout_sessions,
        non_converted_sessions,
        page_to_product_dropoff,
        product_to_cart_dropoff,
        cart_to_checkout_dropoff,
        checkout_to_purchase_dropoff,
        conversion_rate,
        page_to_product_rate,
        product_to_cart_rate,
        cart_to_checkout_rate,
        checkout_completion_rate,
        cart_abandonment_rate,
        checkout_abandonment_rate,
        average_events_per_session,
        average_session_duration_seconds

    from {{ ref('mart_conversion_funnel') }}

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