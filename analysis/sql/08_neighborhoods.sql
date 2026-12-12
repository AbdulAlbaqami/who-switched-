-- Second question, part 1: which neighborhoods' trips INTO the toll zone changed most?
-- Valid trips (D-027, D-045) that end in the toll zone, by where they start: the zone itself, another
-- part of Manhattan, or another borough (pickup area), and each pickup zone. Uber + Lyft vs. yellow,
-- Jan 5 – Dec 31, 2025 vs. the same dates of 2024: the same season, so seasonality drops out. Counts
-- are compared per day, since the 2024 dates include Feb 29.
-- Two readings per row: "switched" = the taxi share moved; "lost or gained" = all three services
-- together fell or rose (where service was lost or gained).
-- One query, three levels (GROUPING SETS): each pickup zone, each pickup area, all trips into the zone.
-- A pickup zone with no trips of a service on those dates counts 0 (EWR has no Uber/Lyft trips into the zone).
-- Window function: each zone's rank by the change in Uber/Lyft trips (1 = largest fall), among zones
-- with at least 10,000 trips into the zone on the 2024 dates.
WITH trips_in AS (
    SELECT CASE WHEN d.pu_group = 'inside'   THEN 'The toll zone itself'
                WHEN z.borough = 'Manhattan' THEN 'Manhattan, outside the zone'
                ELSE z.borough END      AS area,
           d.pu_zone, z.zone_name, d.service, year(d.pickup_date) AS yr, d.valid_trips
    FROM zone_day d
    JOIN zones z ON z.zone_id = d.pu_zone
    WHERE d.do_group = 'inside'
      AND d.pu_group <> 'unknown'
      AND d.service IN ('uber', 'lyft', 'yellow')
      AND (d.pickup_date BETWEEN DATE '2024-01-05' AND DATE '2024-12-31'
           OR d.pickup_date BETWEEN DATE '2025-01-05' AND DATE '2025-12-31')
), n_days AS (
    SELECT DATE '2024-12-31' - DATE '2024-01-05' + 1 AS d24,     -- 362 days (2024 has Feb 29)
           DATE '2025-12-31' - DATE '2025-01-05' + 1 AS d25      -- 361 days
), levels AS (
    SELECT CASE WHEN grouping(pu_zone) = 0 THEN 'zone'
                WHEN grouping(area) = 0    THEN 'area' ELSE 'all' END AS level,
           CASE WHEN grouping(area) = 1 THEN 'All trips into the zone' ELSE area END AS area,
           pu_zone, zone_name,
           coalesce(sum(valid_trips) FILTER (WHERE yr = 2024 AND service IN ('uber', 'lyft')), 0) AS uber_lyft_2024,
           coalesce(sum(valid_trips) FILTER (WHERE yr = 2025 AND service IN ('uber', 'lyft')), 0) AS uber_lyft_2025,
           coalesce(sum(valid_trips) FILTER (WHERE yr = 2024 AND service = 'yellow'), 0)          AS yellow_2024,
           coalesce(sum(valid_trips) FILTER (WHERE yr = 2025 AND service = 'yellow'), 0)          AS yellow_2025
    FROM trips_in
    GROUP BY GROUPING SETS ((area, pu_zone, zone_name), (area), ())
), changes AS (
    SELECT l.*,
           (uber_lyft_2025 / d25) / nullif(uber_lyft_2024 / d24, 0) - 1                               AS uber_lyft_change,
           (yellow_2025 / d25) / nullif(yellow_2024 / d24, 0) - 1                                     AS yellow_change,
           ((uber_lyft_2025 + yellow_2025) / d25) / nullif((uber_lyft_2024 + yellow_2024) / d24, 0) - 1 AS all_change,
           yellow_2024 / nullif(uber_lyft_2024 + yellow_2024, 0)                                      AS taxi_share_2024,
           yellow_2025 / nullif(uber_lyft_2025 + yellow_2025, 0)                                      AS taxi_share_2025,
           level = 'zone' AND uber_lyft_2024 + yellow_2024 >= 10000                          AS ranked
    FROM levels l, n_days
)
SELECT level, area, pu_zone, zone_name,
       uber_lyft_2024, uber_lyft_2025, yellow_2024, yellow_2025,
       uber_lyft_change, yellow_change, all_change,
       taxi_share_2024, taxi_share_2025,
       100 * (taxi_share_2025 - taxi_share_2024) AS taxi_share_change_pts,
       CASE WHEN ranked THEN rank() OVER (PARTITION BY ranked ORDER BY uber_lyft_change) END AS rank_uber_lyft_fall
FROM changes
ORDER BY CASE level WHEN 'all' THEN 0 WHEN 'area' THEN 1 ELSE 2 END, area, uber_lyft_change
