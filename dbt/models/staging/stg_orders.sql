with source_data as (

    select *
    from {{ source('commerceflow_raw', 'orders') }}

),

cleaned as (

    select
        trim(order_id) as order_id,
        trim(customer_id) as customer_id,
        order_timestamp,
        lower(trim(order_status)) as order_status,
        trim(shipping_country) as shipping_country,
        trim(shipping_state) as shipping_state,
        subtotal,
        tax_amount,
        shipping_amount,
        order_total,
        updated_at

    from source_data

)

select *
from cleaned