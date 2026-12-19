-- Synthetic integration fixture only; these are not actual V1 orders.
select 'O1' as order_id, 'V2-DEMO-A' as customer_id, timestamp('2026-11-30T23:59:59Z') as order_timestamp, numeric '10.00' as order_amount
union all select 'O2', 'V2-DEMO-A', timestamp('2026-12-01T00:00:00Z'), numeric '20.00'
union all select 'O3', 'V2-DEMO-A', timestamp('2026-12-02T23:59:59Z'), numeric '30.00'
union all select 'O4', 'V2-DEMO-A', timestamp('2026-12-03T00:00:00Z'), numeric '40.00'
union all select 'O5', 'V2-DEMO-B', timestamp('2026-12-02T00:00:00Z'), numeric '50.00'
union all select 'O6', 'V2-DEMO-B', timestamp('2026-12-01T12:00:00Z'), numeric '60.00'
union all select 'O7', 'V2-DEMO-C', timestamp('2026-12-01T00:00:00Z'), numeric '70.00'
union all select 'O8', 'V2-DEMO-UNKNOWN', timestamp('2026-12-04T00:00:00Z'), numeric '80.00'
