-- Fulfillment speed per store: hours from placement to delivery.
-- Quantiles and ratios come back as DOUBLE, where a value like 35.65 is stored
-- as 35.6499... and would round down. Casting to DECIMAL first rounds half up
-- on the exact value, so results do not depend on the engine or its version.
CREATE OR REPLACE TABLE gold_fulfillment_sla AS
SELECT
    store_id,
    COUNT(*) AS delivered_orders,
    ROUND(CAST(QUANTILE_CONT(DATE_DIFF('minute', placed_at, delivered_at) / 60.0, 0.5)
               AS DECIMAL(18, 6)), 1) AS p50_hours,
    ROUND(CAST(QUANTILE_CONT(DATE_DIFF('minute', placed_at, delivered_at) / 60.0, 0.9)
               AS DECIMAL(18, 6)), 1) AS p90_hours,
    ROUND(CAST(100.0 * COUNT(*) FILTER (WHERE DATE_DIFF('hour', placed_at, delivered_at) <= 72)
               / COUNT(*) AS DECIMAL(18, 6)), 1) AS pct_within_72h
FROM silver_orders
WHERE placed_at IS NOT NULL AND delivered_at IS NOT NULL
GROUP BY store_id
ORDER BY store_id;
