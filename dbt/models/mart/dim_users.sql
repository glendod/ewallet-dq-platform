SELECT
    user_id,
    name,
    email,
    kyc_status,
    dbt_valid_from AS valid_from,
    dbt_valid_to AS valid_to,
    coalesce(dbt_valid_to IS NULL, FALSE) AS is_active
FROM {{ ref('users_snapshot') }}
