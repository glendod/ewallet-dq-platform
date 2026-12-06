{% snapshot users_snapshot %}

{{
    config(
        target_schema='staging',
        unique_key='user_id',
        strategy='timestamp',
        updated_at='updated_at',
        invalidate_hard_deletes=True
    )
}}

SELECT
    user_id,
    name,
    email,
    kyc_status,
    updated_at
FROM {{ ref('stg_users') }}

{% endsnapshot %}