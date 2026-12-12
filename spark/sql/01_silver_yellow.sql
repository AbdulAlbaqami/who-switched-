-- Silver, step 1 (yellow taxis): one raw file cast to the shared trip schema.
-- Runs once per file, so Spark reads each file with its own column types before casting: zone IDs
-- are INT in some files and BIGINT in others, and Spark refuses to read such files together.
-- Placeholders filled in by build_tables.py:
--   ${raw_view}   the raw file, registered as a view
--   ${file_month} the month in the file's name (YYYY-MM)
--   ${cbd_fee}    the toll column, or NULL for files from before Jan 2025, which don't have it
-- payment_type is kept for the fare rule (02_silver_rules.sql): 0 = Flex Fare trip in the TLC's data
-- dictionary (D-045).
-- Timestamps are New York clock times stored without a time zone; the session runs in UTC (D-032),
-- so casting keeps them exactly as written.
SELECT 'yellow'                                 AS service,
       '${file_month}'                          AS file_month,
       CAST(tpep_pickup_datetime  AS TIMESTAMP) AS pickup_ts,
       CAST(tpep_dropoff_datetime AS TIMESTAMP) AS dropoff_ts,
       CAST(PULocationID AS INT)                AS pu_zone,
       CAST(DOLocationID AS INT)                AS do_zone,
       CAST(trip_distance AS DOUBLE)            AS miles,
       CAST(unix_seconds(CAST(tpep_dropoff_datetime AS TIMESTAMP))
            - unix_seconds(CAST(tpep_pickup_datetime AS TIMESTAMP)) AS DOUBLE) / 60 AS minutes,
       CAST(fare_amount AS DOUBLE)              AS fare,
       ${cbd_fee}                               AS cbd_fee,
       CAST(payment_type AS INT)                AS payment_type
FROM ${raw_view}
