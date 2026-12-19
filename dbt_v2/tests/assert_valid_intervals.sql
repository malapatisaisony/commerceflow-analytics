with versions as (
    select *, lead(valid_from) over (
        partition by customer_id order by valid_from
    ) as next_valid_from
    from {{ ref('dim_customers_scd2_v2') }}
)
select *
from versions
where valid_to is distinct from next_valid_from
   or (valid_to is not null and valid_to <= valid_from)
   or is_current is distinct from (valid_to is null)
