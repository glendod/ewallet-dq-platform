WITH source AS (
    SELECT * FROM {{ source('raw_ewallet', 'raw_transactions') }}
),

cleaned AS (
    SELECT
        TRIM(transaction_id) AS transaction_id,
        TRIM(user_id) AS user_id,
        TRIM(merchant_id) AS merchant_id,
        CAST(amount AS NUMBER(18, 2)) AS amount,
        UPPER(TRIM(status)) AS status,
        CAST(transaction_date AS TIMESTAMP_NTZ) AS transaction_date
    FROM source
    WHERE transaction_id IS NOT NULL
)

SELECT
    transaction_id,
    user_id,
    merchant_id,
    amount,
    status,
    transaction_date
FROM cleaned
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY transaction_id
    ORDER BY transaction_date DESC
) = 1
