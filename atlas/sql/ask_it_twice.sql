-- Ask it twice, DuckDB twin of mql/ask_it_twice.json, over gold zone_month in the bucket: valid trips that
-- start or end in the toll zone (toll_trips), per service and for Uber + Lyft, 2024 vs. 2025 by the file's
-- month. The Spark SQL side counts the same thing trip by trip from silver (spark/sql/15_ask_it_twice.sql).
WITH s AS (
    SELECT CAST(substr(month, 1, 4) AS INT) AS year, e.key AS service, e.value.toll_trips AS toll_trips
    FROM (SELECT month, unnest(map_entries(services)) AS e
          FROM read_parquet('${bucket}/gold/zone_month/*.parquet')
          WHERE month BETWEEN '2024-01' AND '2025-12')
    WHERE e.key IN ('uber', 'lyft', 'yellow')
), labelled AS (
    SELECT year, toll_trips, service AS services FROM s
    UNION ALL
    SELECT year, toll_trips, 'uber + lyft' FROM s WHERE service IN ('uber', 'lyft')
)
SELECT services,
       sum(toll_trips) FILTER (WHERE year = 2024) AS trips_2024,
       sum(toll_trips) FILTER (WHERE year = 2025) AS trips_2025,
       sum(toll_trips) FILTER (WHERE year = 2025) / sum(toll_trips) FILTER (WHERE year = 2024) - 1 AS change
FROM labelled
GROUP BY services
ORDER BY services
