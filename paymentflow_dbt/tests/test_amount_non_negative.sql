-- This test FAILS if any rows have a negative amount
-- dbt tests pass when the query returns zero rows
-- dbt tests fail when the query returns one or more rows


SELECT
    transaction_id,
    amount
FROM {{ ref('mart_transactions')}}
WHERE amount < 0