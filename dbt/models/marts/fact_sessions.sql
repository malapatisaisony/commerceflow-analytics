{{ config(materialized='table') }}

with sessions as (

    select *
    from {{ ref('int_customer_sessions') }}

),

final as (

    select
        -- Primary and dimension keys

        session_id,
        customer_id,

        cast(
            format_date('%Y%m%d', session_date)
            as int64
        ) as session_date_key,

        purchase_order_id,

        -- Session information

        session_date,
        session_start_timestamp,
        session_end_timestamp,
        session_duration_seconds,
        device_type,
        traffic_source,

        -- Behavioral event measures

        event_count,
        page_view_count,
        product_view_count,
        add_to_cart_count,
        checkout_count,
        purchase_count,

        -- Funnel indicators

        has_page_view,
        has_product_view,
        has_add_to_cart,
        has_checkout,
        has_purchase,

        -- Abandonment indicators

        is_cart_abandoned,
        is_checkout_abandoned,

        -- Additive session measures

        1 as session_count,

        case
            when has_page_view then 1
            else 0
        end as page_view_session_count,

        case
            when has_product_view then 1
            else 0
        end as product_view_session_count,

        case
            when has_add_to_cart then 1
            else 0
        end as cart_session_count,

        case
            when has_checkout then 1
            else 0
        end as checkout_session_count,

        case
            when has_purchase then 1
            else 0
        end as converted_session_count,

        case
            when is_cart_abandoned then 1
            else 0
        end as abandoned_cart_session_count,

        case
            when is_checkout_abandoned then 1
            else 0
        end as abandoned_checkout_session_count

    from sessions

)

select *
from final