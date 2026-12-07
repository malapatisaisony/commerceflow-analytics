with source_data as (

    select *
    from {{ source('commerceflow_raw', 'order_items') }}

),

cleaned as (

    select
        trim(order_item_id) as order_item_id,
        trim(order_id) as order_id,
        trim(product_id) as product_id,
        quantity,
        unit_price,
        discount_amount,
        line_total

    from source_data

)

select *
from cleaned