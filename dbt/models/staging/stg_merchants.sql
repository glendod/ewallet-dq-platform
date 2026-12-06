WITH source AS (
    SELECT * FROM {{ source('raw_ewallet', 'raw_merchants') }}
),

cleaned AS (
    SELECT
        TRIM(merchant_id) AS merchant_id,
        TRIM(merchant_name) AS merchant_name,
        UPPER(TRIM(category)) AS category,
        CAST(created_at AS TIMESTAMP_NTZ) AS created_at
    FROM source
    WHERE merchant_id IS NOT NULL
)

SELECT
    merchant_id,
    merchant_name,
    category,
    created_at
FROM cleaned
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY merchant_id
    ORDER BY created_at DESC
) = 1
