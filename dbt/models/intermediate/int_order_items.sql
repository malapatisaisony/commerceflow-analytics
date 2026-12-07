with order_items as (

    select *
    from {{ ref('stg_order_items') }}

),

item_summary as (

    select
        order_id,

        count(*) as line_item_count,

        count(distinct product_id)
            as distinct_product_count,

        sum(quantity)
            as total_quantity,

        sum(quantity * unit_price)
            as gross_item_amount,

        sum(discount_amount)
            as total_discount_amount,

        sum(line_total)
            as net_item_amount

    from order_items

    group by order_id

)

select *
from item_summary