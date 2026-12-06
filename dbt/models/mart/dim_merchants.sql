SELECT
    merchant_id,
    merchant_name,
    category,
    created_at
FROM {{ ref('stg_merchants') }}
