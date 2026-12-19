with versioned as (
    select
        customer_id, first_name, last_name, email, signup_date, country, state,
        customer_segment, batch_id, updated_at as valid_from,
        lead(updated_at) over (
            partition by customer_id order by updated_at
        ) as valid_to
    from {{ source('v2_history', 'customers_history') }}
)

select
    concat(customer_id, '|', cast(unix_micros(valid_from) as string)) as customer_version_key,
    *,
    valid_to is null as is_current
from versioned
