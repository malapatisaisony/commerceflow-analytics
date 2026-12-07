with source_data as (

    select *
    from {{ source('commerceflow_raw', 'products') }}

),

cleaned as (

    select
        trim(product_id) as product_id,
        trim(product_name) as product_name,
        trim(category) as category,
        trim(brand) as brand,
        unit_price,
        is_active,
        created_at,
        updated_at

    from source_data

)

select *
from cleaned