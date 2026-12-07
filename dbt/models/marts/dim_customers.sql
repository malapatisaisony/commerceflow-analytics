{{ config(materialized='table') }}

with customers as (

    select *
    from {{ ref('stg_customers') }}

),

final as (

    select
        customer_id,
        first_name,
        last_name,

        concat(
            first_name,
            ' ',
            last_name
        ) as customer_name,

        signup_date,
        country,
        state,
        customer_segment,
        updated_at

    from customers

)

select *
from final