select
    md5(cast(product_id as varchar)) as product_key,

    product_id,
    sku,
    product_name,
    category,
    brand,

    unit_price,
    cost_price,
    is_active,

    created_at,
    updated_at

from {{ ref('stg_products') }}