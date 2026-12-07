with purchases as (

    select
        event_id,
        session_id,
        customer_id,
        order_id,
        event_timestamp

    from {{ ref('stg_events') }}

    where event_type = 'purchase'

),

purchase_validation as (

    select
        p.event_id,
        p.session_id,
        p.order_id,
        p.customer_id,
        o.customer_id as order_customer_id,
        o.order_status,
        p.event_timestamp,
        o.order_timestamp

    from purchases as p

    left join {{ ref('stg_orders') }} as o
        on p.order_id = o.order_id

),

invalid_purchases as (

    select
        event_id,
        order_id,
        'Invalid purchase attribution' as violation

    from purchase_validation

    where order_customer_id is null

        or customer_id is distinct from order_customer_id

        or order_status is null

        or order_status not in (
            'paid',
            'shipped',
            'delivered',
            'refunded'
        )

        or event_timestamp is null

        or order_timestamp is null

        or event_timestamp is distinct from order_timestamp

),

invalid_products as (

    select distinct
        p.event_id,
        p.order_id,
        'Session product not found in order' as violation

    from purchases as p

    inner join {{ ref('stg_events') }} as e
        on p.session_id = e.session_id

    left join {{ ref('stg_order_items') }} as i
        on p.order_id = i.order_id
        and e.product_id = i.product_id

    where e.product_id is not null

        and i.order_item_id is null

)

select *
from invalid_purchases

union all

select *
from invalid_products