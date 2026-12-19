select
    o.*,
    c.customer_version_key,
    c.customer_segment as customer_segment_asof,
    c.valid_from as customer_valid_from,
    c.valid_to as customer_valid_to,
    case when c.customer_version_key is null then 'UNMATCHED' else 'MATCHED' end as customer_match_status
from {{ source('v1_analytics', 'fact_orders') }} o
left join {{ ref('dim_customers_scd2_analytics_v2') }} c
    on o.customer_id = c.customer_id
    and o.order_timestamp >= c.valid_from
    and (o.order_timestamp < c.valid_to or c.valid_to is null)
