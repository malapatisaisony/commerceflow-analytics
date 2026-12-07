select
    session_date_key,
    device_type,
    traffic_source,
    count(*) as duplicate_count

from {{ ref('mart_conversion_funnel') }}

group by
    session_date_key,
    device_type,
    traffic_source

having count(*) > 1