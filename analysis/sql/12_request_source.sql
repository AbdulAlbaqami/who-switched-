-- Who sent the request: valid yellow trips by request source, in the files that record it (Jun - Aug
-- 2026; TLC data dictionary: "HVXXXX = High volume ID", i.e. a request forwarded by Uber HV0003 or
-- Lyft HV0005). This sizes the hardest challenge, Uber and Lyft passing ride requests to
-- taxis, for those three months, and shows how the request source lines up with Flex Fare trips.
-- Window function: each source's share of its toll group's valid yellow trips.
WITH v AS (
    SELECT grp, request_from, payment_type = 0 AS flex_fare, sum(records) AS trips
    FROM yellow_payment
    WHERE request_from <> 'not in file'
      AND other_rules_ok
      AND (fare_sign IN ('zero', 'positive') OR (payment_type = 0 AND fare_sign = 'negative'))
    GROUP BY ALL
)
SELECT grp, request_from, flex_fare, trips,
       trips / sum(trips) OVER (PARTITION BY grp) AS share_of_group
FROM v
ORDER BY grp DESC, trips DESC
