with expected as (
    select count(*) as orders, sum(purchase_order_count) as purchased_orders,
        sum(cancelled_order_count) as cancelled_orders, sum(refunded_order_count) as refunded_orders,
        sum(gross_collected_amount) as gross_collections, sum(refunded_amount) as total_refunds,
        sum(net_collected_amount) as net_collections, sum(net_item_amount) as net_item_amount
    from {{ source('v1_analytics', 'fact_orders') }}
),
actual as (
    select sum(total_orders) as orders, sum(purchased_orders) as purchased_orders,
        sum(cancelled_orders) as cancelled_orders, sum(refunded_orders) as refunded_orders,
        sum(gross_collections) as gross_collections, sum(total_refunds) as total_refunds,
        sum(net_collections) as net_collections, sum(net_item_amount) as net_item_amount
    from {{ ref('mart_customer_segment_asof_v2') }}
)
select e.* from expected e cross join actual a
where to_json_string(e) is distinct from to_json_string(a)
