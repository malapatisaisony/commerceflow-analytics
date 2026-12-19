select customer_id
from {{ ref('dim_customers_scd2_v2') }}
group by customer_id
having countif(is_current) != 1
