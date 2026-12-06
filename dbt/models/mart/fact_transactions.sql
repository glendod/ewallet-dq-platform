{{
    config(
        materialized='incremental',
        unique_key='transaction_id'
    )
}}

SELECT
    src.transaction_id,
    src.user_id,
    src.merchant_id,
    src.amount,
    src.status,
    src.transaction_date
FROM {{ ref('stg_transactions') }} AS src

{% if is_incremental() %}
    WHERE src.transaction_date > (
        SELECT COALESCE(MAX(tgt.transaction_date), '1900-01-01'::TIMESTAMP)
        FROM {{ this }} AS tgt
    )
{% endif %}
