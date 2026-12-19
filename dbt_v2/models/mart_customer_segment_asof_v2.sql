select coalesce(customer_segment_asof, 'unmatched') as customer_segment_asof,
    count(*) as total_orders,
    sum(purchase_order_count) as purchased_orders,
    sum(cancelled_order_count) as cancelled_orders,
    sum(refunded_order_count) as refunded_orders,
    sum(gross_collected_amount) as gross_collections,
    sum(refunded_amount) as total_refunds,
    sum(net_collected_amount) as net_collections,
    sum(net_item_amount) as net_item_amount
from {{ ref('fact_orders_asof_analytics_v2') }}
group by 1
