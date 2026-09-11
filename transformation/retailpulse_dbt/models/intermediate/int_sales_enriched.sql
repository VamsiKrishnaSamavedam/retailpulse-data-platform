with orders as (

    select *
    from {{ ref('stg_orders') }}

),

order_items as (

    select *
    from {{ ref('stg_order_items') }}

),

products as (

    select *
    from {{ ref('stg_products') }}

),

enriched as (

    select
        oi.order_item_id,
        o.order_id,
        o.customer_id,
        oi.product_id,

        o.order_timestamp,
        cast(o.order_timestamp as date) as order_date,
        o.order_status,

        o.shipping_city,
        o.shipping_state,
        o.shipping_country,

        p.product_name,
        p.category,
        p.brand,

        oi.quantity,
        oi.unit_price,
        oi.discount_amount,

        cast(
            oi.quantity * oi.unit_price
            as number(18, 2)
        ) as gross_amount,

        cast(
            (oi.quantity * oi.unit_price)
            - oi.discount_amount
            as number(18, 2)
        ) as net_sales_amount,

        cast(
            oi.quantity * p.cost_price
            as number(18, 2)
        ) as cost_amount,

        cast(
            (
                (oi.quantity * oi.unit_price)
                - oi.discount_amount
            )
            -
            (oi.quantity * p.cost_price)
            as number(18, 2)
        ) as gross_profit

    from order_items oi

    inner join orders o
        on oi.order_id = o.order_id

    inner join products p
        on oi.product_id = p.product_id

)

select *
from enriched