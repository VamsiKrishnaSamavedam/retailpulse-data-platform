with payments as (

    select *
    from {{ ref('stg_payments') }}

),

orders as (

    select
        order_id,
        customer_id
    from {{ ref('stg_orders') }}

)

select
    md5(cast(p.payment_id as varchar)) as payment_key,

    p.payment_id,
    p.order_id,

    md5(cast(o.customer_id as varchar)) as customer_key,

    to_number(
        to_char(
            cast(p.payment_timestamp as date),
            'YYYYMMDD'
        )
    ) as payment_date_key,

    p.payment_method,
    p.payment_status,
    p.amount,
    p.payment_timestamp

from payments p

inner join orders o
    on p.order_id = o.order_id