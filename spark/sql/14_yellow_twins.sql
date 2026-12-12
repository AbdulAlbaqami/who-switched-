-- Yellow payment check, step 3: is a negative-fare record the reversal of a real trip? It is if the
-- same vendor has a positive record with the same pickup and dropoff time, the same zones and the
-- opposite fare (its "twin"). Counted per month and payment type of the negative record.
-- Input: yellow_raw (12_yellow_raw.sql over all yellow files, unioned).
-- Reversals (refunds, disputes) should mostly have a twin; Flex Fare trips should not.
WITH neg AS (
    SELECT file_month, payment_type, vendor, pickup_ts, dropoff_ts, pu_zone, do_zone, fare
    FROM yellow_raw
    WHERE fare < 0
), pos AS (
    SELECT DISTINCT vendor, pickup_ts, dropoff_ts, pu_zone, do_zone, fare
    FROM yellow_raw
    WHERE fare > 0
)
SELECT n.file_month, n.payment_type,
       count(*)      AS negative_records,
       count(p.fare) AS with_positive_twin
FROM neg n
LEFT JOIN pos p
       ON p.vendor <=> n.vendor AND p.pickup_ts <=> n.pickup_ts AND p.dropoff_ts <=> n.dropoff_ts
      AND p.pu_zone <=> n.pu_zone AND p.do_zone <=> n.do_zone AND p.fare = -n.fare
GROUP BY n.file_month, n.payment_type
ORDER BY n.file_month, n.payment_type
