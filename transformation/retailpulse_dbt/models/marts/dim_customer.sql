select
    md5(cast(customer_id as varchar)) as customer_key,

    customer_id,
    first_name,
    last_name,
    email,
    phone,
    city,
    state,
    country,
    signup_date,

    created_at,
    updated_at

from {{ ref('stg_customers') }}