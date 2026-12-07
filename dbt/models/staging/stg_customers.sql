with source_data as (

    select *
    from {{ source('commerceflow_raw', 'customers') }}

),

cleaned as (

    select
        trim(customer_id) as customer_id,
        trim(first_name) as first_name,
        trim(last_name) as last_name,
        lower(trim(email)) as email,
        signup_date,
        trim(country) as country,
        trim(state) as state,
        trim(customer_segment) as customer_segment,
        updated_at

    from source_data

)

select *
from cleaned