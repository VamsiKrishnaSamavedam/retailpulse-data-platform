with source as (

    select *
    from {{ source('retailpulse_silver', 'payments') }}

),

cleaned as (

    select
        cast("payment_id" as number(38, 0))       as payment_id,
        cast("order_id" as number(38, 0))         as order_id,

        trim("payment_method")                    as payment_method,
        trim("payment_status")                    as payment_status,

        cast("amount" as number(18, 2))           as amount,

        "payment_timestamp"                       as payment_timestamp,
        "created_at"                              as created_at,

        "ingestion_date"                          as ingestion_date,
        "_source_file"                            as source_file,
        "_silver_processed_at"                    as silver_processed_at

    from source

)

select *
from cleaned