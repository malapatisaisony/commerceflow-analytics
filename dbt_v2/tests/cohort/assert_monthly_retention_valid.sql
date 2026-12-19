select *
from {{ ref('mart_monthly_purchase_retention_v2') }}
where month >= observation_end
    or active_customers != new_customers + returning_customers
    or least(active_customers, new_customers, returning_customers,
        previous_active_customers, retained_from_previous) < 0
    or retained_from_previous > least(previous_active_customers, returning_customers)
    or (previous_active_customers = 0 and monthly_retention_rate is not null)
    or (previous_active_customers > 0 and (
        monthly_retention_rate is null or monthly_retention_rate not between 0 and 1
        or abs(monthly_retention_rate - safe_divide(retained_from_previous,
            previous_active_customers)) > 0.000000001))
