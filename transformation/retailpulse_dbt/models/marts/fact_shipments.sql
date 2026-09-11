with shipments as (

    select *
    from {{ ref('stg_shipments') }}

),

orders as (

    select
        order_id,
        customer_id
    from {{ ref('stg_orders') }}

)

select
    md5(cast(s.shipment_id as varchar)) as shipment_key,

    s.shipment_id,
    s.order_id,

    md5(cast(o.customer_id as varchar)) as customer_key,

    case
        when s.shipped_at is not null
        then to_number(
            to_char(
                cast(s.shipped_at as date),
                'YYYYMMDD'
            )
        )
    end as shipped_date_key,

    case
        when s.delivered_at is not null
        then to_number(
            to_char(
                cast(s.delivered_at as date),
                'YYYYMMDD'
            )
        )
    end as delivered_date_key,

    s.carrier,
    s.tracking_number,
    s.shipping_status,

    s.shipped_at,
    s.delivered_at,

    case
        when s.shipped_at is not null
         and s.delivered_at is not null
        then datediff(
            day,
            cast(s.shipped_at as date),
            cast(s.delivered_at as date)
        )
    end as shipping_days

from shipments s

inner join orders o
    on s.order_id = o.order_id