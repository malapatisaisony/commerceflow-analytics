with line_item_validation as (

    select
        order_item_id,
        order_id,
        product_id,
        quantity,
        unit_price,
        discount_amount,
        line_total,

        quantity * unit_price as gross_amount,

        (quantity * unit_price)
            - discount_amount
            as expected_line_total

    from {{ ref('stg_order_items') }}

)

select *
from line_item_validation

where quantity is null
    or unit_price is null
    or discount_amount is null
    or line_total is null
    or quantity <= 0
    or unit_price <= 0
    or discount_amount < 0
    or discount_amount > gross_amount
    or line_total is distinct from expected_line_total