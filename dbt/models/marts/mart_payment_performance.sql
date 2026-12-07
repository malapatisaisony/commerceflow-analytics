{{ config(materialized='table') }}

with payments as (

    select *
    from {{ ref('fact_payments') }}

),

dates as (

    select *
    from {{ ref('dim_date') }}

),

payment_summary as (

    select
        payment_date_key,
        payment_method,

        -- Transaction counts

        sum(transaction_count)
            as total_transactions,

        sum(successful_transaction_count)
            as successful_transactions,

        sum(refund_transaction_count)
            as refund_transactions,

        sum(failed_transaction_count)
            as failed_transactions,

        sum(pending_transaction_count)
            as pending_transactions,

        -- Customer and order measures

        count(distinct order_id)
            as unique_orders,

        count(distinct customer_id)
            as unique_customers,

        -- Financial measures

        sum(gross_collected_amount)
            as gross_collected_amount,

        sum(refunded_amount)
            as refunded_amount,

        sum(net_collected_amount)
            as net_collected_amount,

        sum(
            case
                when is_failed then transaction_amount
                else numeric '0.00'
            end
        ) as failed_payment_amount,

        sum(
            case
                when is_pending then transaction_amount
                else numeric '0.00'
            end
        ) as pending_payment_amount

    from payments

    group by
        payment_date_key,
        payment_method

),

combined as (

    select
        p.payment_date_key,
        d.calendar_date as payment_date,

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

        p.successful_transactions
            + p.failed_transactions
            as resolved_payment_attempts,

        -- Customer and order measures

        p.unique_orders,
        p.unique_customers,

        -- Financial measures

        p.gross_collected_amount,
        p.refunded_amount,
        p.net_collected_amount,
        p.failed_payment_amount,
        p.pending_payment_amount

    from payment_summary as p

    left join dates as d
        on p.payment_date_key = d.date_key

),

final as (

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

    from combined

)

select *
from final