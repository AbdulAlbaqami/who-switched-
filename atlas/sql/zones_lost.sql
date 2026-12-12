-- DuckDB twin of mql/zones_lost.json, over gold zone_month: pickup zones outside the toll zone (border zones
-- included: they are outside, D-004), ranked by the change in Uber + Lyft trips into the toll zone,
-- 2025 vs. 2024 by the file's month, among zones with at least 100,000 such trips in 2024. For a zone
-- outside the toll zone, toll_trips = trips that end inside it, i.e. trips into the zone.
WITH d AS (
    SELECT zone_id, zone_name, borough, CAST(substr(month, 1, 4) AS INT) AS year,
           coalesce(services['uber'].toll_trips, 0) + coalesce(services['lyft'].toll_trips, 0) AS uber_lyft,
           coalesce(services['yellow'].toll_trips, 0) AS yellow
    FROM read_parquet('${bucket}/gold/zone_month/*.parquet')
    WHERE month BETWEEN '2024-01' AND '2025-12' AND toll_group <> 'inside'
), z AS (
    SELECT zone_id, any_value(zone_name) AS zone_name, any_value(borough) AS borough,
           sum(uber_lyft) FILTER (WHERE year = 2024) AS uber_lyft_2024,
           sum(uber_lyft) FILTER (WHERE year = 2025) AS uber_lyft_2025,
           sum(yellow)    FILTER (WHERE year = 2024) AS yellow_2024,
           sum(yellow)    FILTER (WHERE year = 2025) AS yellow_2025
    FROM d
    GROUP BY zone_id
)
SELECT zone_id, zone_name, borough, uber_lyft_2024, uber_lyft_2025, yellow_2024, yellow_2025,
       uber_lyft_2025 / uber_lyft_2024 - 1       AS uber_lyft_change,
       yellow_2025 / nullif(yellow_2024, 0) - 1  AS yellow_change
FROM z
WHERE uber_lyft_2024 >= 100000
ORDER BY uber_lyft_change, zone_id
LIMIT 5
