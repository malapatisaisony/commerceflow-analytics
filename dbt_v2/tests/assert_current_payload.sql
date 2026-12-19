with expected as (
    select 'V2-DEMO-A' as customer_id, 'loyal' as customer_segment, timestamp('2026-12-03T00:00:00Z') as valid_from
    union all select 'V2-DEMO-B', 'regular', timestamp('2026-12-02T00:00:00Z')
    union all select 'V2-DEMO-C', 'new', timestamp('2026-12-01T00:00:00Z')
)
select coalesce(e.customer_id, a.customer_id) as customer_id
from expected e
full outer join {{ ref('dim_customers_current_v2') }} a on e.customer_id = a.customer_id
where e.customer_id is null or a.customer_id is null
   or e.customer_segment is distinct from a.customer_segment
   or e.valid_from is distinct from a.valid_from
   or not a.is_current or a.valid_to is not null
