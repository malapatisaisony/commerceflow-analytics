with source_data as (

    select *
    from {{ source('commerceflow_raw', 'payments') }}

),

cleaned as (

    select
        trim(payment_id) as payment_id,
        trim(order_id) as order_id,
        payment_timestamp,
        lower(trim(payment_method)) as payment_method,
        lower(trim(payment_status)) as payment_status,
        amount

    from source_data

)

select *
from cleaned