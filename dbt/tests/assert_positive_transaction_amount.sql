SELECT
    transaction_id,
    user_id,
    merchant_id,
    amount,
    transaction_date
FROM {{ ref('fact_transactions') }}
WHERE amount <= 0
