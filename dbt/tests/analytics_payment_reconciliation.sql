with dates as (

    select *
    from {{ ref('dim_date') }}

),

expected_payments as (

    select
        payment_date_key,
        payment_method,

        -- Transaction counts

        count(*)
            as total_transactions,

        countif(payment_status = 'successful')
            as successful_transactions,

        countif(payment_status = 'refunded')
            as refund_transactions,

        countif(payment_status = 'failed')
            as failed_transactions,

        countif(payment_status = 'pending')
            as pending_transactions,

        countif(
            payment_status in ('successful', 'failed')
        ) as resolved_payment_attempts,

        -- Customer and order measures

        count(distinct order_id)
            as unique_orders,

        count(distinct customer_id)
            as unique_customers,

        -- Financial measures

        sum(
            if(
                payment_status = 'successful',
                transaction_amount,
                0
            )
        ) as gross_collected_amount,

        sum(
            if(
                payment_status = 'refunded',
                -transaction_amount,
                0
            )
        ) as refunded_amount,

        sum(
            if(
                payment_status in ('successful', 'refunded'),
                transaction_amount,
                0
            )
        ) as net_collected_amount,

        sum(
            if(
                payment_status = 'failed',
                transaction_amount,
                0
            )
        ) as failed_payment_amount,

        sum(
            if(
                payment_status = 'pending',
                transaction_amount,
                0
            )
        ) as pending_payment_amount

    from {{ ref('fact_payments') }}

    group by
        payment_date_key,
        payment_method

),

expected_base as (

    select
        p.payment_date_key,
        d.calendar_date as payment_date,

        -- Calendar attributes

        d.year,
        d.quarter,
        d.month_number,
        d.month_name,
        d.year_month,
        d.iso_year,
        d.iso_week,
        d.day_name,
        d.is_weekend,

        p.payment_method,

        -- Transaction measures

        p.total_transactions,
        p.successful_transactions,
        p.refund_transactions,
        p.failed_transactions,
        p.pending_transactions,
        p.resolved_payment_attempts,

        -- Customer and order measures

        p.unique_orders,
        p.unique_customers,

        -- Financial measures

        p.gross_collected_amount,
        p.refunded_amount,
        p.net_collected_amount,
        p.failed_payment_amount,
        p.pending_payment_amount

    from expected_payments as p

    left join dates as d
        on p.payment_date_key = d.date_key

),

expected as (

    select
        *,

        -- Payment performance KPIs

        round(
            100 * safe_divide(
                successful_transactions,
                resolved_payment_attempts
            ),
            2
        ) as payment_success_rate,

        round(
            100 * safe_divide(
                failed_transactions,
                resolved_payment_attempts
            ),
            2
        ) as payment_failure_rate,

        round(
            safe_divide(
                gross_collected_amount,
                successful_transactions
            ),
            2
        ) as average_successful_payment,

        round(
            safe_divide(
                refunded_amount,
                refund_transactions
            ),
            2
        ) as average_refund_amount,

        round(
            100 * safe_divide(
                refunded_amount,
                gross_collected_amount
            ),
            2
        ) as refund_to_collection_ratio

    from expected_base

),

actual as (

    select
        payment_date_key,
        payment_date,
        year,
        quarter,
        month_number,
        month_name,
        year_month,
        iso_year,
        iso_week,
        day_name,
        is_weekend,
        payment_method,
        total_transactions,
        successful_transactions,
        refund_transactions,
        failed_transactions,
        pending_transactions,
        resolved_payment_attempts,
        unique_orders,
        unique_customers,
        gross_collected_amount,
        refunded_amount,
        net_collected_amount,
        failed_payment_amount,
        pending_payment_amount,
        payment_success_rate,
        payment_failure_rate,
        average_successful_payment,
        average_refund_amount,
        refund_to_collection_ratio

    from {{ ref('mart_payment_performance') }}

),

missing_or_incorrect as (

    select * from expected

    except distinct

    select * from actual

),

unexpected_or_incorrect as (

    select * from actual

    except distinct

    select * from expected

)

select
    'missing_or_incorrect' as failure_type,
    *

from missing_or_incorrect

union all

select
    'unexpected_or_incorrect' as failure_type,
    *

from unexpected_or_incorrect