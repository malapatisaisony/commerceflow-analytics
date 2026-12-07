with expected_sessions as (

    select *
    from {{ ref('int_customer_sessions') }}

),

actual_sessions as (

    select *
    from {{ ref('fact_sessions') }}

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

    -- Dimension keys

    or a.customer_id
        is distinct from e.customer_id

    or a.purchase_order_id
        is distinct from e.purchase_order_id

    or a.session_date_key
        is distinct from cast(
            format_date('%Y%m%d', e.session_date)
            as int64
        )

    -- Session attributes

    or a.session_date
        is distinct from e.session_date

    or a.device_type
        is distinct from e.device_type

    or a.traffic_source
        is distinct from e.traffic_source

    -- Session timestamps and duration

    or a.session_start_timestamp
        is distinct from e.session_start_timestamp

    or a.session_end_timestamp
        is distinct from e.session_end_timestamp

    or a.session_duration_seconds
        is distinct from e.session_duration_seconds

    -- Behavioral event measures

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

    -- Boolean funnel indicators

    or a.has_page_view
        is distinct from e.has_page_view

    or a.has_product_view
        is distinct from e.has_product_view

    or a.has_add_to_cart
        is distinct from e.has_add_to_cart

    or a.has_checkout
        is distinct from e.has_checkout

    or a.has_purchase
        is distinct from e.has_purchase

    -- Abandonment indicators

    or a.is_cart_abandoned
        is distinct from e.is_cart_abandoned

    or a.is_checkout_abandoned
        is distinct from e.is_checkout_abandoned

    -- Additive session measures

    or a.session_count
        is distinct from 1

    or a.page_view_session_count
        is distinct from (
            case when e.has_page_view then 1 else 0 end
        )

    or a.product_view_session_count
        is distinct from (
            case when e.has_product_view then 1 else 0 end
        )

    or a.cart_session_count
        is distinct from (
            case when e.has_add_to_cart then 1 else 0 end
        )

    or a.checkout_session_count
        is distinct from (
            case when e.has_checkout then 1 else 0 end
        )

    or a.converted_session_count
        is distinct from (
            case when e.has_purchase then 1 else 0 end
        )

    or a.abandoned_cart_session_count
        is distinct from (
            case
                when e.is_cart_abandoned then 1
                else 0
            end
        )

    or a.abandoned_checkout_session_count
        is distinct from (
            case
                when e.is_checkout_abandoned then 1
                else 0
            end
        )