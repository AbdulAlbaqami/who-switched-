-- DuckDB twin of mql/fees_2025.json, over gold zone_month: congestion fees charged in 2025 (file months
-- 2025-01..12) on valid trips picked up in a known zone, per service, and each service's share of the total.
-- Fees are the trip records' cbd_congestion_fee (1.50 dollars per Uber/Lyft trip, 0.75 per yellow trip).
WITH s AS (
    SELECT e.key AS service, sum(e.value.fee_sum) AS fees, sum(e.value.fee_paid_trips) AS fee_paid_trips
    FROM (SELECT unnest(map_entries(services)) AS e
          FROM read_parquet('${bucket}/gold/zone_month/*.parquet')
          WHERE month BETWEEN '2025-01' AND '2025-12')
    GROUP BY 1
)
SELECT service, fees, fee_paid_trips, fees / sum(fees) OVER () AS share_of_fees
FROM s
ORDER BY fees DESC
