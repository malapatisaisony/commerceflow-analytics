with ranked_events as (

    select
        event_id,
        session_id,
        event_type,
        event_timestamp,

        case event_type
            when 'page_view' then 1
            when 'product_view' then 2
            when 'add_to_cart' then 3
            when 'checkout_started' then 4
            when 'purchase' then 5
            else 0
        end as expected_position

    from {{ ref('stg_events') }}

),

ordered_events as (

    select
        *,

        row_number() over (
            partition by session_id
            order by
                event_timestamp,
                expected_position,
                event_id
        ) as actual_position

    from ranked_events

)

select *
from ordered_events

where expected_position != actual_position
    or event_timestamp is null
    or nullif(session_id, '') is null