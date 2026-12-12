-- Yellow payment check, step 1: one raw yellow file (bronze) with the columns silver does not keep.
-- Runs once per file, like 01_silver_yellow.sql (column types drift between files).
-- Placeholders filled in by run_checks.py:
--   ${raw_view}        the raw file, registered as a view
--   ${file_month}      the month in the file's name (YYYY-MM)
--   ${request_source}  the request_source column (in the files from 2026-06 on), or the text
--                      '(not in file)' for older files
-- payment_type, from the TLC's yellow data dictionary (Nov 5, 2026): 0 = Flex Fare trip,
-- 1 = credit card, 2 = cash, 3 = no charge, 4 = dispute, 5 = unknown, 6 = voided trip.
-- request_source = "origin of e-hail request": CC = call center, A = company's own app,
-- HVXXXX = high-volume (Uber HV0003, Lyft HV0005) ID, EHXXXX = e-hail ID.
SELECT '${file_month}'                          AS file_month,
       CAST(VendorID AS INT)                    AS vendor,
       CAST(tpep_pickup_datetime  AS TIMESTAMP) AS pickup_ts,
       CAST(tpep_dropoff_datetime AS TIMESTAMP) AS dropoff_ts,
       CAST(PULocationID AS INT)                AS pu_zone,
       CAST(DOLocationID AS INT)                AS do_zone,
       CAST(trip_distance AS DOUBLE)            AS miles,
       CAST(payment_type AS INT)                AS payment_type,
       CAST(fare_amount AS DOUBLE)              AS fare,
       CAST(total_amount AS DOUBLE)             AS total,
       ${request_source}                        AS request_source
FROM ${raw_view}
