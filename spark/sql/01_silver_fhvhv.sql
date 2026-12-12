-- Silver, step 1 (Uber/Lyft, the TLC's "fhvhv" files): one raw file cast to the shared trip schema.
-- Same placeholders and time-zone note as 01_silver_yellow.sql.
-- The licence number names the company: HV0003 = Uber, HV0005 = Lyft; any other value is kept as
-- other_hv (the footer counts include every high-volume company, so these rows are needed for check 1).
-- fare = base_passenger_fare (before tolls, fees and tips), the closest match to the taxi meter fare.
SELECT CASE hvfhs_license_num WHEN 'HV0003' THEN 'uber'
                              WHEN 'HV0005' THEN 'lyft'
                              ELSE 'other_hv' END AS service,
       '${file_month}'                     AS file_month,
       CAST(pickup_datetime  AS TIMESTAMP) AS pickup_ts,
       CAST(dropoff_datetime AS TIMESTAMP) AS dropoff_ts,
       CAST(PULocationID AS INT)           AS pu_zone,
       CAST(DOLocationID AS INT)           AS do_zone,
       CAST(trip_miles AS DOUBLE)          AS miles,
       CAST(trip_time AS DOUBLE) / 60      AS minutes,
       CAST(base_passenger_fare AS DOUBLE) AS fare,
       ${cbd_fee}                          AS cbd_fee,
       CAST(NULL AS INT)                   AS payment_type   -- yellow only
FROM ${raw_view}
