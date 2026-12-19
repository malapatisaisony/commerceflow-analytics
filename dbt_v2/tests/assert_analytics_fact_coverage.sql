with totals as (
    select count(*) as orders, count(distinct order_id) as unique_orders,
        countif(customer_match_status = 'MATCHED') as matched,
        countif(customer_valid_to is not null) as historical_orders,
        countif(customer_valid_to is null) as current_version_orders
    from {{ ref('fact_orders_asof_analytics_v2') }}
)
select * from totals
where orders != 3000 or unique_orders != 3000 or matched != 3000
   or historical_orders < 50 or current_version_orders < 50
