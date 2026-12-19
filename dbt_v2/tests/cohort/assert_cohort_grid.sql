select cohort_month
from {{ ref('mart_customer_cohort_retention_v2') }}
group by cohort_month
having count(*) != count(distinct month_offset)
    or min(month_offset) != 0
    or max(month_offset) != least(12, date_diff(max(observation_end), cohort_month, month) - 1)
    or count(*) != max(month_offset) + 1
    or count(distinct cohort_size) != 1
