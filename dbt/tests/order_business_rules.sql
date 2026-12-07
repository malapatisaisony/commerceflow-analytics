with item_counts as (

    select
        order_id,
        count(*) as item_count

    from {{ ref('stg_order_items') }}

    group by order_id

),

order_validation as (

    select
        o.order_id,
        o.subtotal,
        o.tax_amount,
        coalesce(i.item_count, 0) as item_count,

        round(
            o.subtotal * numeric '0.08',
            2
        ) as expected_tax

    from {{ ref('stg_orders') }} as o

    left join item_counts as i
        on o.order_id = i.order_id

)

select *
from order_validation

where item_count < 1
    or item_count > 4
    or subtotal is null
    or tax_amount is null
    or tax_amount is distinct from expected_tax