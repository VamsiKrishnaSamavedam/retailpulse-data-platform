with source as (

    select *
    from {{ source('retailpulse_silver', 'order_items') }}

),

cleaned as (

    select
        cast("order_item_id" as number(38, 0))    as order_item_id,
        cast("order_id" as number(38, 0))         as order_id,
        cast("product_id" as number(38, 0))       as product_id,

        cast("quantity" as integer)               as quantity,
        cast("unit_price" as number(18, 2))       as unit_price,

        cast(
            coalesce("discount_amount", 0)
            as number(18, 2)
        )                                         as discount_amount,

        "created_at"                              as created_at,

        "ingestion_date"                          as ingestion_date,
        "_source_file"                            as source_file,
        "_silver_processed_at"                    as silver_processed_at

    from source

)

select *
from cleaned