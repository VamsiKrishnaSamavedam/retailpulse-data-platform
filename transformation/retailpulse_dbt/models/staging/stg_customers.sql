with source as (

    select *
    from {{ source('retailpulse_silver', 'customers') }}

),

cleaned as (

    select
        cast("customer_id" as number(38, 0))      as customer_id,
        trim("first_name")                        as first_name,
        trim("last_name")                         as last_name,
        lower(trim("email"))                      as email,
        trim("phone")                             as phone,
        trim("city")                              as city,
        trim("state")                             as state,
        trim("country")                           as country,

        "signup_date"                             as signup_date,
        "created_at"                              as created_at,
        "updated_at"                              as updated_at,

        "ingestion_date"                          as ingestion_date,
        "_source_file"                            as source_file,
        "_silver_processed_at"                    as silver_processed_at

    from source

)

select *
from cleaned