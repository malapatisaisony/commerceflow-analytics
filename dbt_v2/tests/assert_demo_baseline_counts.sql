with counts as (
    select
        (select count(*) from {{ ref('dim_customers_scd2_v2') }}) as history_rows,
        (select count(*) from {{ ref('dim_customers_current_v2') }}) as current_rows,
        (select count(*) from {{ ref('fact_orders_customer_asof_v2') }}) as order_rows,
        (select countif(customer_match_status = 'UNMATCHED')
         from {{ ref('fact_orders_customer_asof_v2') }}) as unmatched_rows,
        (select sum(order_amount) from {{ ref('fact_orders_customer_asof_v2') }}) as total_amount
)
select * from counts
where history_rows != 5 or current_rows != 3 or order_rows != 8
   or unmatched_rows != 2 or total_amount is distinct from numeric '360.00'
