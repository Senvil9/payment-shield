-- This model joins fact_transactions with all three dimensions
-- so analysts get everything in one flat table
-- no more manual joins every time

SELECT
    ft.transaction_id,
    ft.ts_event,
    ft.amount,
    ft.currency,
    ft.channel,
    ft.auth_result,
    ft.location,
    ft.country,
    ft.is_fraud_flagged,

    -- from dim_date
    dd.full_date        AS txn_date,
    dd.year             AS txn_year,
    dd.month            AS txn_month,
    dd.month_name       AS txn_month_name,
    dd.QUARTER          AS txn_quater,
    dd.day_name         AS txn_day_name,
    dd.is_weekend,

    -- from dim_card
    dc.card_hash,
    dc.risk_tier,

    -- from dim_merchant
    dm.merchant_id,
    dm.mcc,
    dm.is_blacklisted   AS merchant_blacklisted,

    -- derived columns
    CASE
        WHEN ft.auth_result = 'APPROVED' THEN TRUE
        ELSE FALSE
    END AS is_approved,

    CASE
        WHEN ft.amount > 10000 THEN 'HIGH'
        WHEN ft.amount > 1000 THEN 'MEDIUM'
        ELSE 'LOW'
    END AS amount_band

FROM {{ source('warehouse', 'fact_transactions') }} ft
LEFT JOIN {{ source('warehouse', 'dim_date') }}     dd ON ft.date_key       = dd.date_key
LEFT JOIN {{ source('warehouse', 'dim_card') }}      dc ON ft.card_key     = dc.card_key
LEFT JOIN {{ source('warehouse', 'dim_merchant') }}  dm ON ft.merchant_key = dm.merchant_key