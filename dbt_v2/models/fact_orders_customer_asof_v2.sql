-- Event-time dimension lookup. Preserve unmatched orders.
select
    o.order_id,
    o.customer_id,
    o.order_timestamp,
    o.order_amount,
    c.customer_version_key,
    c.customer_segment,
    c.valid_from as customer_valid_from,
    c.valid_to as customer_valid_to,
    case when c.customer_version_key is null then 'UNMATCHED'
         else 'MATCHED' end as customer_match_status
from {{ ref('demo_orders_v2') }} o
left join {{ ref('dim_customers_scd2_v2') }} c
    on o.customer_id = c.customer_id
    and o.order_timestamp >= c.valid_from
    and (o.order_timestamp < c.valid_to or c.valid_to is null)
