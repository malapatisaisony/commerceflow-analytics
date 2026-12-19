with source_counts as (
    select customer_id, count(*) as n
    from {{ source('v2_history', 'customers_history') }}
    group by customer_id
),
dimension_counts as (
    select customer_id, count(*) as n
    from {{ ref('dim_customers_scd2_v2') }}
    group by customer_id
)
select coalesce(s.customer_id, d.customer_id) as customer_id, s.n as source_rows, d.n as dimension_rows
from source_counts s
full outer join dimension_counts d on s.customer_id = d.customer_id
where s.n is distinct from d.n
