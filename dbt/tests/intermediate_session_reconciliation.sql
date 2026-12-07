with expected_sessions as (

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

    from {{ ref('stg_events') }}

    group by session_id

),

actual_sessions as (

    select *
    from {{ ref('int_customer_sessions') }}

)

select
    coalesce(e.session_id, a.session_id)
        as session_id,

    e.event_count as expected_event_count,
    a.event_count as actual_event_count,

    e.purchase_count as expected_purchase_count,
    a.purchase_count as actual_purchase_count

from expected_sessions as e

full outer join actual_sessions as a
    on e.session_id = a.session_id

where e.session_id is null

    or a.session_id is null

    or a.customer_id
        is distinct from e.customer_id

    or a.device_type
        is distinct from e.device_type

    or a.traffic_source
        is distinct from e.traffic_source

    or a.session_start_timestamp
        is distinct from e.session_start_timestamp

    or a.session_end_timestamp
        is distinct from e.session_end_timestamp

    or a.session_date
        is distinct from date(e.session_start_timestamp)

    or a.event_count
        is distinct from e.event_count

    or a.page_view_count
        is distinct from e.page_view_count

    or a.product_view_count
        is distinct from e.product_view_count

    or a.add_to_cart_count
        is distinct from e.add_to_cart_count

    or a.checkout_count
        is distinct from e.checkout_count

    or a.purchase_count
        is distinct from e.purchase_count

    or a.purchase_order_id
        is distinct from e.purchase_order_id

    or a.session_duration_seconds
        is distinct from timestamp_diff(
            e.session_end_timestamp,
            e.session_start_timestamp,
            second
        )

    or a.has_page_view
        is distinct from (e.page_view_count > 0)

    or a.has_product_view
        is distinct from (e.product_view_count > 0)

    or a.has_add_to_cart
        is distinct from (e.add_to_cart_count > 0)

    or a.has_checkout
        is distinct from (e.checkout_count > 0)

    or a.has_purchase
        is distinct from (e.purchase_count > 0)

    or a.is_cart_abandoned
        is distinct from (
            e.add_to_cart_count > 0
            and e.purchase_count = 0
        )

    or a.is_checkout_abandoned
        is distinct from (
            e.checkout_count > 0
            and e.purchase_count = 0
        )