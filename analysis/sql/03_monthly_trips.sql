-- EDA, shape over the full window: trips per TLC file month and service, all and valid (D-027).
-- file_month is the TLC file a trip came from, so `trips` must equal each file's footer count.
SELECT file_month, service,
       sum(trips)       AS trips,
       sum(valid_trips) AS valid_trips
FROM zone_day
GROUP BY file_month, service
ORDER BY file_month, service
