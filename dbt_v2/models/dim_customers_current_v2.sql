select *
from {{ ref('dim_customers_scd2_v2') }}
where is_current
