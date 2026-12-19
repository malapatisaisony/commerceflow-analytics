select
    p.product_id, p.product_name, p.category, p.brand, p.unit_price, p.is_active,
    i.supplier_code, i.available_quantity, i.snapshot_date, i.extracted_at,
    case when i.product_id is null then 'MISSING'
         when i.available_quantity = 0 then 'OUT_OF_STOCK'
         else 'IN_STOCK' end as inventory_status
from {{ source('inventory_product_catalog', 'products') }} p
left join {{ ref('stg_inventory_api_v2') }} i on p.product_id = i.product_id
