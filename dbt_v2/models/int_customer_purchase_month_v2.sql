-- A purchaser is active once per calendar month, independent of repeat orders.
-- Omit the month containing the last source order because it may be incomplete.
with observation as (
    select date_trunc(max(order_date), month) as observation_end
    from {{ ref('fact_orders_asof_analytics_v2') }}
),
activity as (
    select distinct customer_id, date_trunc(order_date, month) as purchase_month,
        observation_end
    from {{ ref('fact_orders_asof_analytics_v2') }}
    cross join observation
    where is_purchase and order_date < observation_end
)
select customer_id, purchase_month,
    min(purchase_month) over (partition by customer_id) as cohort_month,
    observation_end
from activity
