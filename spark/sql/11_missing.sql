-- EDA missing values: per service and year, how many silver trips have no value in each column.
-- Input: trips (silver). cbd_fee is missing by design before 2025 (the files have no such column);
-- payment_type is NULL for Uber/Lyft by design (only yellow records it).
SELECT service, CAST(substr(file_month, 1, 4) AS INT) AS year,
       count(*)                        AS trips,
       count_if(pickup_ts IS NULL)     AS pickup_ts_missing,
       count_if(dropoff_ts IS NULL)    AS dropoff_ts_missing,
       count_if(pu_zone IS NULL)       AS pu_zone_missing,
       count_if(do_zone IS NULL)       AS do_zone_missing,
       count_if(miles IS NULL)         AS miles_missing,
       count_if(minutes IS NULL)       AS minutes_missing,
       count_if(fare IS NULL)          AS fare_missing,
       count_if(cbd_fee IS NULL)       AS cbd_fee_missing,
       count_if(payment_type IS NULL)  AS payment_type_missing
FROM trips
GROUP BY 1, 2
ORDER BY 1, 2
