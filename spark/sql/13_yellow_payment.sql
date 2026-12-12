-- Yellow payment check, step 2: every raw yellow record by month, toll group, payment type, fare sign,
-- request source and whether it passes the four quality rules other than the fare rule (D-044, D-045).
-- Inputs: yellow_raw (12_yellow_raw.sql over all yellow files, unioned), zones.
-- Answers: how many negative-fare records are Flex Fare trips vs. refunds and disputes; how many trips
-- the fare rule changes; how Flex Fare trips grew around the toll in the toll zone vs. elsewhere; and,
-- for the files that record it (2026-06 on), how many yellow trips came from Uber or Lyft.
-- The four other rules are written exactly as in 02_silver_rules.sql, so with the fare rule
-- (fare >= 0, or Flex Fare with a fare recorded) this table gives each month's valid yellow trips
-- from the raw files, an independent check on silver.
-- toll group as in the DiD: a toll-zone trip starts or ends in an inside zone (D-005).
WITH y AS (
    SELECT r.*,
           CASE WHEN pz.toll_group = 'inside' OR dz.toll_group = 'inside'
                THEN 'toll-zone trips' ELSE 'other trips' END AS grp,
           CAST(unix_seconds(dropoff_ts) - unix_seconds(pickup_ts) AS DOUBLE) / 60 AS minutes
    FROM yellow_raw r
    LEFT JOIN zones pz ON pz.zone_id = r.pu_zone
    LEFT JOIN zones dz ON dz.zone_id = r.do_zone
)
SELECT file_month, grp, payment_type,
       CASE WHEN fare IS NULL THEN 'missing' WHEN fare < 0 THEN 'negative'
            WHEN fare = 0 THEN 'zero' ELSE 'positive' END                       AS fare_sign,
       CASE WHEN request_source = '(not in file)'                    THEN 'not in file'
            WHEN request_source IS NULL OR trim(request_source) = '' THEN 'blank'
            WHEN request_source = 'HV0003'                           THEN 'Uber (HV0003)'
            WHEN request_source = 'HV0005'                           THEN 'Lyft (HV0005)'
            WHEN request_source LIKE 'HV%'                           THEN 'other high-volume'
            WHEN request_source = 'A'                                THEN 'own app'
            WHEN request_source = 'CC'                               THEN 'call center'
            WHEN request_source LIKE 'EH%'                           THEN 'e-hail company'
            ELSE concat('other: ', request_source) END                          AS request_from,
       coalesce(pu_zone BETWEEN 1 AND 263 AND do_zone BETWEEN 1 AND 263
                AND date_format(pickup_ts, 'yyyy-MM') = file_month
                AND miles > 0 AND miles <= 100
                AND minutes > 0 AND minutes <= 180, false)                      AS other_rules_ok,
       count(*)   AS records,
       sum(fare)  AS fare_sum,
       sum(total) AS total_sum
FROM y
GROUP BY 1, 2, 3, 4, 5, 6
ORDER BY 1, 2, 3, 4, 5, 6
