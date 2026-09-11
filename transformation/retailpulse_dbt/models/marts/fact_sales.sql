with sales as (

    select *
    from {{ ref('int_sales_enriched') }}

)

select
    md5(cast(order_item_id as varchar)) as sales_key,

    order_item_id,
    order_id,

    md5(cast(customer_id as varchar)) as customer_key,
    md5(cast(product_id as varchar)) as product_key,

    to_number(
        to_char(order_date, 'YYYYMMDD')
    ) as order_date_key,

    order_status,

    shipping_city,
    shipping_state,
    shipping_country,

    quantity,
    unit_price,
    discount_amount,

    gross_amount,
    net_sales_amount,
    cost_amount,
    gross_profit

from sales