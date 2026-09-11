with source as (

    select *
    from {{ source('retailpulse_silver', 'shipments') }}

),

cleaned as (

    select
        cast("shipment_id" as number(38, 0))      as shipment_id,
        cast("order_id" as number(38, 0))         as order_id,

        trim("carrier")                           as carrier,
        trim("tracking_number")                   as tracking_number,
        trim("shipping_status")                   as shipping_status,

        "shipped_at"                              as shipped_at,
        "delivered_at"                            as delivered_at,
        "created_at"                              as created_at,
        "updated_at"                              as updated_at,

        "ingestion_date"                          as ingestion_date,
        "_source_file"                            as source_file,
        "_silver_processed_at"                    as silver_processed_at

    from source

)

select *
from cleaned