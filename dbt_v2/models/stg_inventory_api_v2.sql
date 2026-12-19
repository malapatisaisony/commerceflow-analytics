select product_id, supplier_code, available_quantity, snapshot_date, extracted_at
from {{ source('inventory_api', 'inventory_api_snapshots_v2') }}
qualify row_number() over (partition by product_id order by snapshot_date desc, extracted_at desc) = 1
