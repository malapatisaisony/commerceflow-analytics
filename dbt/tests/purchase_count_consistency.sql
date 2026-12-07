with purchase_counts as (

    select
        order_id,
        count(*) as purchase_count

    from {{ ref('stg_events') }}

    where event_type = 'purchase'

    group by order_id

),

order_validation as (

    select
        o.order_id,
        o.order_status,

        coalesce(p.purchase_count, 0)
            as actual_purchase_count,

        case
            when o.order_status in (
                'paid',
                'shipped',
                'delivered',
                'refunded'
            )
                then 1
            else 0
        end as expected_purchase_count

    from {{ ref('stg_orders') }} as o

    left join purchase_counts as p
        on o.order_id = p.order_id

)

select *
from order_validation

where actual_purchase_count
    != expected_purchase_count