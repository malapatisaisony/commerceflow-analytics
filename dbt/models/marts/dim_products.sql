{{ config(materialized='table') }}

with products as (

    select *
    from {{ ref('stg_products') }}

),

final as (

    select
        product_id,
        product_name,
        category,
        brand,
        unit_price,
        is_active,

        case
            when is_active then 'Active'
            else 'Inactive'
        end as product_status,

        created_at,
        updated_at

    from products

)

select *
from final