with expected as (
    select order_id, customer_id, order_timestamp, order_total, gross_collected_amount, refunded_amount,
        net_collected_amount, net_item_amount, purchase_order_count, refunded_order_count, cancelled_order_count
    from {{ source('v1_analytics', 'fact_orders') }}
), actual as (
    select order_id, customer_id, order_timestamp, order_total, gross_collected_amount, refunded_amount,
        net_collected_amount, net_item_amount, purchase_order_count, refunded_order_count, cancelled_order_count
    from {{ ref('fact_orders_asof_analytics_v2') }}
)
select coalesce(e.order_id, a.order_id) as order_id
from expected e
full outer join actual a on e.order_id = a.order_id
where e.order_id is null or a.order_id is null
   or to_json_string(e) is distinct from to_json_string(a)
