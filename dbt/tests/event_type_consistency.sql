select
    event_id,
    event_type,
    product_id,
    order_id,
    device_type,
    traffic_source

from {{ ref('stg_events') }}

where event_type is null

    or event_type not in (
        'page_view',
        'product_view',
        'add_to_cart',
        'checkout_started',
        'purchase'
    )

    or (
        event_type in (
            'product_view', 'add_to_cart'
        )
        and nullif(product_id, '') is null
    )

    or (
        event_type not in (
            'product_view', 'add_to_cart'
        )
        and product_id is not null
    )

    or (
        event_type = 'purchase'
        and nullif(order_id, '') is null
    )

    or (
        event_type != 'purchase'
        and order_id is not null
    )

    or device_type is null

    or device_type not in (
        'mobile',
        'desktop',
        'tablet'
    )

    or traffic_source is null

    or traffic_source not in (
        'organic_search',
        'direct',
        'paid_search',
        'social_media',
        'email',
        'referral'
    )