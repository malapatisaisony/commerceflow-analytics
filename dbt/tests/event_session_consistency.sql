with session_summary as (

    select
        session_id,

        count(distinct customer_id)
            as customer_count,

        count(distinct device_type)
            as device_count,

        count(distinct traffic_source)
            as traffic_source_count,

        countif(
            customer_id is null
            or device_type is null
            or traffic_source is null
        ) as missing_value_count

    from {{ ref('stg_events') }}

    group by session_id

),

session_totals as (

    select
        count(*) as total_sessions

    from session_summary

)

select
    session_id,
    'Invalid session attributes' as violation

from session_summary

where nullif(session_id, '') is null
    or customer_count != 1
    or device_count != 1
    or traffic_source_count != 1
    or missing_value_count > 0

union all

select
    cast(null as string) as session_id,
    'Unexpected total session count' as violation

from session_totals

where total_sessions != 5000