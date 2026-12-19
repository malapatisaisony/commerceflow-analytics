with expected as (
    select 'O1' as order_id, cast(null as string) as segment, cast(null as timestamp) as valid_from
    union all select 'O2', 'new', timestamp('2026-12-01T00:00:00Z')
    union all select 'O3', 'new', timestamp('2026-12-01T00:00:00Z')
    union all select 'O4', 'loyal', timestamp('2026-12-03T00:00:00Z')
    union all select 'O5', 'regular', timestamp('2026-12-02T00:00:00Z')
    union all select 'O6', 'new', timestamp('2026-12-01T00:00:00Z')
    union all select 'O7', 'new', timestamp('2026-12-01T00:00:00Z')
    union all select 'O8', cast(null as string), cast(null as timestamp)
)
select coalesce(e.order_id, a.order_id) as order_id
from expected e
full outer join {{ ref('fact_orders_customer_asof_v2') }} a on e.order_id = a.order_id
where e.order_id is null or a.order_id is null
   or e.segment is distinct from a.customer_segment
   or e.valid_from is distinct from a.customer_valid_from
   or a.customer_match_status is distinct from
       (case when e.segment is null then 'UNMATCHED' else 'MATCHED' end)
   or (e.segment is null) is distinct from (a.customer_version_key is null)
