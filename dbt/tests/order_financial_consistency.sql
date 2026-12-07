with item_totals as (

    select
        order_id,
        count(*) as item_count,
        sum(line_total) as calculated_subtotal

    from {{ ref('stg_order_items') }}

    group by order_id

),

order_validation as (

    select
        o.order_id,
        o.subtotal,
        i.calculated_subtotal,
        i.item_count,
        o.tax_amount,
        o.shipping_amount,
        o.order_total,

        o.subtotal
            + o.tax_amount
            + o.shipping_amount
            as calculated_order_total

    from {{ ref('stg_orders') }} as o

    left join item_totals as i
        on o.order_id = i.order_id

)

select *
from order_validation

where item_count is null
    or subtotal is null
    or tax_amount is null
    or shipping_amount is null
    or order_total is null
    or subtotal is distinct from calculated_subtotal
    or order_total is distinct from calculated_order_total