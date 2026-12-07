with row_counts as (

    select
        'customers' as dataset_name,
        (select count(*) from {{ source('commerceflow_raw', 'customers') }}) as raw_count,
        (select count(*) from {{ ref('stg_customers') }}) as staging_count

    union all

    select
        'products',
        (select count(*) from {{ source('commerceflow_raw', 'products') }}),
        (select count(*) from {{ ref('stg_products') }})

    union all

    select
        'orders',
        (select count(*) from {{ source('commerceflow_raw', 'orders') }}),
        (select count(*) from {{ ref('stg_orders') }})

    union all

    select
        'order_items',
        (select count(*) from {{ source('commerceflow_raw', 'order_items') }}),
        (select count(*) from {{ ref('stg_order_items') }})

    union all

    select
        'payments',
        (select count(*) from {{ source('commerceflow_raw', 'payments') }}),
        (select count(*) from {{ ref('stg_payments') }})

    union all

    select
        'events',
        (select count(*) from {{ source('commerceflow_raw', 'events') }}),
        (select count(*) from {{ ref('stg_events') }})

)

select
    dataset_name,
    raw_count,
    staging_count
from row_counts
where raw_count != staging_count