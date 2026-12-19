with versions as (
    select *, lead(valid_from) over (partition by customer_id order by valid_from) as next_from
    from {{ ref('dim_customers_scd2_analytics_v2') }}
), totals as (
    select count(*) as versions, count(distinct customer_id) as customers, countif(is_current) as current_rows,
        countif(valid_to is distinct from next_from or (valid_to is not null and valid_to <= valid_from)) as invalid_intervals
    from versions
)
select * from totals
where versions != 1050 or customers != 1000 or current_rows != 1000 or invalid_intervals != 0
