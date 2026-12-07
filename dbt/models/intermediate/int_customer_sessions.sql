with events as (

    select *
    from {{ ref('stg_events') }}

),

session_summary as (

    select
        session_id,

        min(customer_id) as customer_id,
        min(device_type) as device_type,
        min(traffic_source) as traffic_source,

        min(event_timestamp)
            as session_start_timestamp,

        max(event_timestamp)
            as session_end_timestamp,

        count(*) as event_count,

        countif(
            event_type = 'page_view'
        ) as page_view_count,

        countif(
            event_type = 'product_view'
        ) as product_view_count,

        countif(
            event_type = 'add_to_cart'
        ) as add_to_cart_count,

        countif(
            event_type = 'checkout_started'
        ) as checkout_count,

        countif(
            event_type = 'purchase'
        ) as purchase_count,

        max(
            case
                when event_type = 'purchase'
                    then order_id
            end
        ) as purchase_order_id

    from events

    group by session_id

),

final as (

    select
        *,

        date(session_start_timestamp)
            as session_date,

        timestamp_diff(
            session_end_timestamp,
            session_start_timestamp,
            second
        ) as session_duration_seconds,

        page_view_count > 0
            as has_page_view,

        product_view_count > 0
            as has_product_view,

        add_to_cart_count > 0
            as has_add_to_cart,

        checkout_count > 0
            as has_checkout,

        purchase_count > 0
            as has_purchase,

        (
            add_to_cart_count > 0
            and purchase_count = 0
        ) as is_cart_abandoned,

        (
            checkout_count > 0
            and purchase_count = 0
        ) as is_checkout_abandoned

    from session_summary

)

select *
from final