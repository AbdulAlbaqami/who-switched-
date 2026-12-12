-- Ask it twice (D-012): Uber + Lyft trips in the toll zone, 2025 vs. 2024, and the same for yellow taxis.
-- Way 1: Spark SQL over silver, one row per trip (spark/sql/15_ask_it_twice.sql, checks/ask_it_twice).
-- Way 2: the zone_month documents (the ones loaded into Atlas), summed here in DuckDB; the MQL
--        aggregation over the same documents in Atlas is the third count (atlas/, step 10).
-- Same definition in both: valid trips starting or ending in the toll zone, by the file's month.
-- The TLC's published figures for the toll's first year vs. 2024 (Uber/Lyft -4.5%, taxis +17%)
-- use the TLC's own definitions, so they are compared, not expected to match.
WITH spark AS (
    SELECT CASE WHEN service = 'yellow' THEN 'yellow' ELSE 'uber + lyft' END AS services, year,
           sum(toll_trips) AS trips
    FROM ask_it_twice_spark
    GROUP BY 1, 2
), docs AS (
    SELECT unnest(map_keys(services)) AS service, unnest(map_values(services)) AS v, month
    FROM zone_month
), zm AS (
    SELECT CASE WHEN service = 'yellow' THEN 'yellow' ELSE 'uber + lyft' END AS services,
           CAST(substr(month, 1, 4) AS INT) AS year, sum(v.toll_trips) AS trips
    FROM docs
    WHERE service IN ('uber', 'lyft', 'yellow') AND month BETWEEN '2024-01' AND '2025-12'
    GROUP BY 1, 2
)
SELECT s.services,
       max(s.trips) FILTER (WHERE s.year = 2024) AS spark_2024,
       max(s.trips) FILTER (WHERE s.year = 2025) AS spark_2025,
       max(z.trips) FILTER (WHERE z.year = 2024) AS zone_month_2024,
       max(z.trips) FILTER (WHERE z.year = 2025) AS zone_month_2025,
       max(s.trips) FILTER (WHERE s.year = 2025) / max(s.trips) FILTER (WHERE s.year = 2024) - 1 AS change,
       CASE s.services WHEN 'uber + lyft' THEN -0.045 ELSE 0.17 END AS tlc_published_change
FROM spark s
JOIN zm z ON z.services = s.services AND z.year = s.year
GROUP BY s.services
ORDER BY s.services
