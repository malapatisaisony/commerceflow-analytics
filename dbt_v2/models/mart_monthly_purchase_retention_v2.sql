-- Distinguish all returning purchasers from consecutive-month retained purchasers.
with activity as (
    select * from {{ ref('int_customer_purchase_month_v2') }}
),
bounds as (
    select min(purchase_month) as first_month, max(observation_end) as observation_end
    from activity
),
months as (
    select month, observation_end
    from bounds
    cross join unnest(generate_date_array(first_month,
        date_sub(observation_end, interval 1 month), interval 1 month)) as month
),
counts as (
    select a.purchase_month as month, count(*) as active_customers,
        countif(a.cohort_month = a.purchase_month) as new_customers,
        countif(a.cohort_month < a.purchase_month) as returning_customers,
        countif(p.customer_id is not null) as retained_from_previous
    from activity a
    left join activity p on a.customer_id = p.customer_id
        and p.purchase_month = date_sub(a.purchase_month, interval 1 month)
    group by a.purchase_month
),
filled as (
    select m.month, m.observation_end, coalesce(c.active_customers, 0) as active_customers,
        coalesce(c.new_customers, 0) as new_customers,
        coalesce(c.returning_customers, 0) as returning_customers,
        coalesce(c.retained_from_previous, 0) as retained_from_previous
    from months m
    left join counts c using(month)
),
previous as (
    select *, coalesce(lag(active_customers) over(order by month), 0) as previous_active_customers
    from filled
)
select *, safe_divide(retained_from_previous, previous_active_customers) as monthly_retention_rate
from previous
