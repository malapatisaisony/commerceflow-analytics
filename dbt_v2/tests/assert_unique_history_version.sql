select customer_id, updated_at, count(*) as duplicate_count
from {{ source('v2_history', 'customers_history') }}
group by customer_id, updated_at
having count(*) != 1
