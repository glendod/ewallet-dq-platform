WITH source AS (
    SELECT * FROM {{ source('raw_ewallet', 'raw_users') }}
),

cleaned AS (
    SELECT
        TRIM(user_id) AS user_id,
        TRIM(name) AS name,
        LOWER(TRIM(email)) AS email,
        UPPER(TRIM(kyc_status)) AS kyc_status,
        CAST(updated_at AS TIMESTAMP_NTZ) AS updated_at
    FROM source
    WHERE user_id IS NOT NULL
)

SELECT
    user_id,
    name,
    email,
    kyc_status,
    updated_at
FROM cleaned
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY user_id
    ORDER BY updated_at DESC
) = 1
