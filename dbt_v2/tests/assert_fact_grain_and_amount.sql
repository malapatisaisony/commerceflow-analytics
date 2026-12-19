with expected as (
    select order_id, count(*) as n, sum(order_amount) as total
    from {{ ref('demo_orders_v2') }}
    group by order_id
),
actual as (
    select order_id, count(*) as n, sum(order_amount) as total
    from {{ ref('fact_orders_customer_asof_v2') }}
    group by order_id
)
select coalesce(e.order_id, a.order_id) as order_id
from expected e
full outer join actual a on e.order_id = a.order_id
where e.n is distinct from a.n or e.total is distinct from a.total
