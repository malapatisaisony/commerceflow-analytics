-- Only fully observed months, including real zero-activity months, up to M12.
with cohorts as (
    select cohort_month, observation_end, count(distinct customer_id) as cohort_size
    from {{ ref('int_customer_purchase_month_v2') }}
    group by cohort_month, observation_end
),
grid as (
    select cohort_month, observation_end, cohort_size, month_offset,
        date_add(cohort_month, interval month_offset month) as activity_month
    from cohorts
    cross join unnest(generate_array(0, least(12,
        date_diff(observation_end, cohort_month, month) - 1))) as month_offset
),
activity as (
    select cohort_month, purchase_month, count(*) as active_customers
    from {{ ref('int_customer_purchase_month_v2') }}
    group by cohort_month, purchase_month
)
select g.cohort_month, g.activity_month, g.month_offset, g.observation_end,
    g.cohort_size, coalesce(a.active_customers, 0) as active_customers,
    safe_divide(coalesce(a.active_customers, 0), g.cohort_size) as retention_rate
from grid g
left join activity a
    on a.cohort_month = g.cohort_month and a.purchase_month = g.activity_month
