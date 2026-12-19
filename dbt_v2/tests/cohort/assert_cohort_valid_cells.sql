select *
from {{ ref('mart_customer_cohort_retention_v2') }}
where month_offset not between 0 and 12
    or activity_month >= observation_end
    or date_diff(activity_month, cohort_month, month) != month_offset
    or cohort_size <= 0
    or active_customers not between 0 and cohort_size
    or retention_rate not between 0 and 1
    or abs(retention_rate - safe_divide(active_customers, cohort_size)) > 0.000000001
    or (month_offset = 0 and active_customers != cohort_size)
