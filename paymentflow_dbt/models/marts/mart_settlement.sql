-- Daily settlement report per merchant
-- This is what gets exported to CSV at the end of each day

SELECT
    dd.full_date        AS settlment_date,
    dm.merchant_id,
    s.currency,
    s.total_txns,
    s.approved_count,
    s.declined_count,
    s.gross_amount,
    s.approved_amount,
    s.fee_amount,
    s.net_settlement,
    ROUND(
        s.approved_count::NUMERIC / NULLIF(s.total_txns, 0) * 100,
        2
    ) AS approval_rate_pct

FROM {{ source('warehouse', 'fact_settlement_daily') }} s
JOIN {{ source('warehouse', 'dim_date') }} dd ON s.date_key             = dd.date_key
JOIN {{ source('warehouse', 'dim_merchant') }} dm ON s.merchant_key     = dm.merchant_key
ORDER BY dd.full_date DESC, s.gross_amount DESC