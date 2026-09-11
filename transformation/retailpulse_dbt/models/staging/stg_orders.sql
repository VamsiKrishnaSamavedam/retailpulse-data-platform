with source as (

    select *
    from {{ source('retailpulse_silver', 'orders') }}

),

cleaned as (

    select
        cast("order_id" as number(38, 0))         as order_id,
        cast("customer_id" as number(38, 0))      as customer_id,

        trim("order_status")                      as order_status,
        "order_timestamp"                         as order_timestamp,

        trim("shipping_city")                     as shipping_city,
        trim("shipping_state")                    as shipping_state,
        trim("shipping_country")                  as shipping_country,

        "created_at"                              as created_at,
        "updated_at"                              as updated_at,

        "ingestion_date"                          as ingestion_date,
        "_source_file"                            as source_file,
        "_silver_processed_at"                    as silver_processed_at

    from source

)

select *
from cleaned