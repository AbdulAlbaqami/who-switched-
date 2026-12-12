-- Load the inputs from Cloud Storage into DuckDB (D-040). Each table is read from the bucket once per
-- run (about 55 MB), then every query runs in memory.
-- ${bucket} = gs://<GCS_BUCKET from .env>, filled in by notebooks/02_analysis.ipynb.

-- Gold, written by the Spark job (spark/sql/05_gold_zone_day.sql, 06_gold_zone_month.sql).
-- zone_day: day x service x pickup zone x dropoff group (inside / border / outside / unknown).
CREATE OR REPLACE TABLE zone_day AS
SELECT * FROM read_parquet('${bucket}/gold/zone_day/*.parquet');
-- zone_month: pickup zone x month, each service's numbers nested (the future Atlas documents).
CREATE OR REPLACE TABLE zone_month AS
SELECT * FROM read_parquet('${bucket}/gold/zone_month/*.parquet');

-- The Spark job's checks (spark/sql/07_check_layers.sql, 08_quality_profile.sql).
CREATE OR REPLACE TABLE quality_profile AS
SELECT * FROM read_csv('${bucket}/checks/quality_profile/*.csv', header = true,
                       types = {'file_month': 'VARCHAR'});
CREATE OR REPLACE TABLE layers AS
SELECT * FROM read_csv('${bucket}/checks/layers/*.csv', header = true,
                       types = {'file_month': 'VARCHAR'});

-- Reference files: each TLC file's row count from its footer (Phase 1 notebook), and the zones with
-- their toll group, built exactly as spark/sql/00_zones.sql does.
CREATE OR REPLACE TABLE footer_counts AS
SELECT * FROM read_csv('${bucket}/ref/monthly_trip_counts.csv', header = true,
                       types = {'month': 'VARCHAR'});
CREATE OR REPLACE TABLE zones AS
SELECT CAST(z.LocationID AS INT) AS zone_id,
       z.Borough                 AS borough,
       z.Zone                    AS zone_name,
       CASE WHEN CAST(z.LocationID AS INT) NOT BETWEEN 1 AND 263 THEN 'unknown'
            WHEN t.label = 'inside'       THEN 'inside'
            WHEN t.label = 'check on map' THEN 'border'
            ELSE 'outside' END   AS toll_group
FROM read_csv('${bucket}/ref/taxi_zone_lookup.csv', header = true) z
LEFT JOIN read_csv('${bucket}/ref/toll_zone_list.csv', header = true) t
       ON CAST(t.pu_zone AS INT) = CAST(z.LocationID AS INT);

-- Second source (bronze): MTA Daily Ridership and Traffic, one row per day per mode
-- (ingest/fetch_mta_ridership.sh; D-038).
CREATE OR REPLACE TABLE mta AS
SELECT CAST(date AS DATE) AS date, mode, CAST(count AS BIGINT) AS n
FROM read_csv('${bucket}/raw/mta/mta_daily_ridership.csv', header = true);

-- Step 10's checks job (spark/run_checks.py, D-041, D-045): the EDA profile over all silver trips, the
-- histograms and missing values, the yellow payment-type tables read from the raw files, and the Spark
-- SQL side of ask it twice.
CREATE OR REPLACE TABLE profile AS
SELECT * FROM read_csv('${bucket}/checks/profile/*.csv', header = true);
CREATE OR REPLACE TABLE histograms AS
SELECT * FROM read_csv('${bucket}/checks/histograms/*.csv', header = true, types = {'bin': 'DOUBLE'});
CREATE OR REPLACE TABLE missing AS
SELECT * FROM read_csv('${bucket}/checks/missing/*.csv', header = true);
CREATE OR REPLACE TABLE yellow_payment AS
SELECT * FROM read_csv('${bucket}/checks/yellow_payment/*.csv', header = true,
                       types = {'file_month': 'VARCHAR', 'payment_type': 'INTEGER', 'request_from': 'VARCHAR'});
CREATE OR REPLACE TABLE yellow_twins AS
SELECT * FROM read_csv('${bucket}/checks/yellow_twins/*.csv', header = true,
                       types = {'file_month': 'VARCHAR', 'payment_type': 'INTEGER'});
CREATE OR REPLACE TABLE ask_it_twice_spark AS
SELECT * FROM read_csv('${bucket}/checks/ask_it_twice/*.csv', header = true);
