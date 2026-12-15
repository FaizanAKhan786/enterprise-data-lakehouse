with methods as (
    select 'card' as payment_method, 'credit_debit' as payment_group, 240 as standard_fee_bps
    union all
    select 'apple_pay', 'digital_wallet', 220
    union all
    select 'google_pay', 'digital_wallet', 220
    union all
    select 'paypal', 'digital_wallet', 290
    union all
    select 'bank_transfer', 'bank_rail', 50
    union all
    select distinct
        payment_method,
        'other' as payment_group,
        250 as standard_fee_bps
    from {{ ref('stg_payments') }}
    where payment_method not in ('card', 'apple_pay', 'google_pay', 'paypal', 'bank_transfer')
)

select
    {{ surrogate_key(['payment_method']) }} as payment_method_key,
    payment_method,
    payment_group,
    standard_fee_bps
from methods
