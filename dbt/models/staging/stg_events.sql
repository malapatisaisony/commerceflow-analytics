with source_data as (

    select *
    from {{ source('commerceflow_raw', 'events') }}

),

cleaned as (

    select
        trim(event_id) as event_id,
        trim(customer_id) as customer_id,
        trim(session_id) as session_id,
        event_timestamp,
        lower(trim(event_type)) as event_type,
        trim(product_id) as product_id,
        lower(trim(device_type)) as device_type,
        lower(trim(traffic_source)) as traffic_source,
        trim(order_id) as order_id

    from source_data

)

select *
from cleaned