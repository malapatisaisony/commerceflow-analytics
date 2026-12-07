select
    payment_date_key,
    payment_method,
    count(*) as duplicate_count

from {{ ref('mart_payment_performance') }}

group by
    payment_date_key,
    payment_method

having count(*) > 1