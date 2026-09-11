with source as (

    select *
    from {{ source('retailpulse_silver', 'products') }}

),

cleaned as (

    select
        cast("product_id" as number(38, 0))       as product_id,
        trim("sku")                               as sku,
        trim("product_name")                      as product_name,
        trim("category")                          as category,
        trim("brand")                             as brand,

        cast("unit_price" as number(18, 2))       as unit_price,
        cast("cost_price" as number(18, 2))       as cost_price,

        "is_active"                               as is_active,
        "created_at"                              as created_at,
        "updated_at"                              as updated_at,

        "ingestion_date"                          as ingestion_date,
        "_source_file"                            as source_file,
        "_silver_processed_at"                    as silver_processed_at

    from source

)

select *
from cleaned