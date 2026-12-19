with cohorts as (
    select cohort_month as month, sum(cohort_size) as cohort_size
    from {{ ref('mart_customer_cohort_retention_v2') }}
    where month_offset = 0
    group by cohort_month
)
select m.month
from {{ ref('mart_monthly_purchase_retention_v2') }} m
full outer join cohorts c using(month)
where m.month is null or m.new_customers != coalesce(c.cohort_size, 0)
