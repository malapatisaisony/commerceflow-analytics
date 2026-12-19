select customer_id, purchase_month
from {{ ref('int_customer_purchase_month_v2') }}
group by customer_id, purchase_month
having count(*) != 1
    or min(cohort_month) > purchase_month
    or purchase_month >= min(observation_end)
