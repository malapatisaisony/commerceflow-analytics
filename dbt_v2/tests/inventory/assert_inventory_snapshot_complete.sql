select snapshot_date
from {{ source('inventory_api', 'inventory_api_snapshots_v2') }}
group by snapshot_date
having count(*) != 20 or count(distinct product_id) != 20
   or count(distinct extracted_at) != 1 or countif(date(extracted_at) != snapshot_date) != 0
   or countif(available_quantity < 0) != 0
