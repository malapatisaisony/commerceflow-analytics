with payments as (

    select *
    from {{ ref('stg_payments') }}

),

payment_summary as (

    select
        order_id,

        count(*) as payment_transaction_count,

        countif(
            payment_status = 'successful'
        ) as successful_payment_count,

        countif(
            payment_status = 'refunded'
        ) as refund_count,

        countif(
            payment_status = 'pending'
        ) as pending_payment_count,

        countif(
            payment_status = 'failed'
        ) as failed_payment_count,

        sum(
            case
                when payment_status = 'successful'
                    then amount
                else numeric '0.00'
            end
        ) as gross_collected_amount,

        sum(
            case
                when payment_status = 'refunded'
                    then -amount
                else numeric '0.00'
            end
        ) as refunded_amount,

        min(payment_timestamp)
            as first_payment_timestamp,

        max(payment_timestamp)
            as latest_payment_timestamp

    from payments

    group by order_id

),

final as (

    select
        *,

        gross_collected_amount
            - refunded_amount
            as net_collected_amount

    from payment_summary

)

select *
from final