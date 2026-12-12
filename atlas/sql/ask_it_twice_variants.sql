-- How the definition moves the ask-it-twice number (gap to the TLC's published -4.5% / +17%), over gold
-- zone_day in the bucket (a separate table from zone_month: day x service x pickup zone x dropoff group).
-- A toll-zone trip starts or ends in an inside zone (D-005); pickup zone 1-263 as in zone_month.
--   A  valid trips, by the file's month, 2025 vs. 2024              (our definition: = ask it twice)
--   B  every trip, no quality rules (D-027), by the file's month
--   C  valid trips, same dates a year apart: Jan 5 - Dec 31, 2025 vs. 2024 (the toll's first year)
--   D  valid trips without Flex Fare trips (yellow payment_type 0, app-booked; D-045), by the file's month
--   E  valid trips per day, Jan 1 - Sep 30, 2025 vs. 2024: the basis of the published figures (the MTA's
--      one-year evaluation, Jan 2026, as cited in the TLC's February 2026 For-Hire Vehicle License Review:
--      HV FHV trips that crossed the zone -4.5%, taxi trips +17%, average daily trips, Jan-Sep 2025 vs. 2024)
--   F  as E, but every trip (no quality rules)
-- Columns trips_2024 / trips_2025 are totals for A-D and trips per day for E-F (see basis).
WITH t AS (
    SELECT CASE WHEN service = 'yellow' THEN 'yellow' ELSE 'uber + lyft' END AS services, *
    FROM read_parquet('${bucket}/gold/zone_day/*.parquet')
    WHERE service IN ('uber', 'lyft', 'yellow') AND pu_zone BETWEEN 1 AND 263
      AND (pu_group = 'inside' OR do_group = 'inside')
), v AS (
    SELECT services, 'A valid trips, file months (ours)' AS variant, 'trips' AS basis,
           sum(valid_trips) FILTER (WHERE file_month LIKE '2024%') AS trips_2024,
           sum(valid_trips) FILTER (WHERE file_month LIKE '2025%') AS trips_2025
    FROM t GROUP BY 1
    UNION ALL
    SELECT services, 'B all trips, no quality rules', 'trips',
           sum(trips) FILTER (WHERE file_month LIKE '2024%'),
           sum(trips) FILTER (WHERE file_month LIKE '2025%')
    FROM t GROUP BY 1
    UNION ALL
    SELECT services, 'C valid trips, Jan 5 - Dec 31', 'trips',
           sum(valid_trips) FILTER (WHERE pickup_date BETWEEN DATE '2024-01-05' AND DATE '2024-12-31'),
           sum(valid_trips) FILTER (WHERE pickup_date BETWEEN DATE '2025-01-05' AND DATE '2025-12-31')
    FROM t GROUP BY 1
    UNION ALL
    SELECT services, 'D valid trips without Flex Fare trips', 'trips',
           sum(valid_trips - valid_flex_trips) FILTER (WHERE file_month LIKE '2024%'),
           sum(valid_trips - valid_flex_trips) FILTER (WHERE file_month LIKE '2025%')
    FROM t GROUP BY 1
    UNION ALL
    SELECT services, 'E valid trips per day, Jan 1 - Sep 30 (published basis)', 'trips per day',
           sum(valid_trips) FILTER (WHERE pickup_date BETWEEN DATE '2024-01-01' AND DATE '2024-09-30') / 274.0,
           sum(valid_trips) FILTER (WHERE pickup_date BETWEEN DATE '2025-01-01' AND DATE '2025-09-30') / 273.0
    FROM t GROUP BY 1
    UNION ALL
    SELECT services, 'F all trips per day, Jan 1 - Sep 30', 'trips per day',
           sum(trips) FILTER (WHERE pickup_date BETWEEN DATE '2024-01-01' AND DATE '2024-09-30') / 274.0,
           sum(trips) FILTER (WHERE pickup_date BETWEEN DATE '2025-01-01' AND DATE '2025-09-30') / 273.0
    FROM t GROUP BY 1
)
SELECT services, variant, basis, trips_2024, trips_2025, trips_2025 / trips_2024 - 1 AS change,
       CASE services WHEN 'uber + lyft' THEN -0.045 ELSE 0.17 END AS published_change
FROM v
ORDER BY services, variant
