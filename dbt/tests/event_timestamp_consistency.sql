select
    e.event_id,
    e.customer_id,
    e.product_id,
    e.event_timestamp,
    c.updated_at as customer_updated_at,
    p.created_at as product_created_at

from {{ ref('stg_events') }} as e

left join {{ ref('stg_customers') }} as c
    on e.customer_id = c.customer_id

left join {{ ref('stg_products') }} as p
    on e.product_id = p.product_id

where e.event_timestamp is null

    or c.updated_at is null

    or e.event_timestamp < c.updated_at

    or (
        e.product_id is not null

        and (
            p.created_at is null
            or e.event_timestamp < p.created_at
        )
    )