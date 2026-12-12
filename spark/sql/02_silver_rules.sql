-- Silver, step 2: the five data-quality rules (D-027), one column each, and is_valid.
-- Input: trips_cast (every raw file cast by 01_silver_*.sql, unioned).
-- Nothing is dropped. A trip that fails a rule keeps its row, so the counts still match the TLC's own
-- file counts exactly; every analysis then uses valid trips only (is_valid = all five rules pass).
-- A missing value fails its rule (coalesce to false).
WITH flagged AS (
    SELECT service, file_month, pickup_ts, dropoff_ts,
           CAST(pickup_ts AS DATE) AS pickup_date,
           hour(pickup_ts)         AS pickup_hour,
           pu_zone, do_zone, miles, minutes, fare, cbd_fee, payment_type,
           -- 1. both zones known: 1-263 (264 = unknown, 265 = outside NYC)
           coalesce(pu_zone BETWEEN 1 AND 263 AND do_zone BETWEEN 1 AND 263, false) AS ok_zone,
           -- 2. the pickup falls in the month the file is for (catches junk dates)
           coalesce(date_format(pickup_ts, 'yyyy-MM') = file_month, false)         AS ok_date,
           -- 3. a real distance
           coalesce(miles > 0 AND miles <= 100, false)                              AS ok_miles,
           -- 4. a real duration
           coalesce(minutes > 0 AND minutes <= 180, false)                          AS ok_minutes,
           -- 5. a fare that is not a void or refund record. A yellow Flex Fare trip (payment_type 0,
           --    the TLC's data dictionary) is a real trip whose fare field can be negative: it passes
           --    as long as a fare is recorded (D-045).
           coalesce(fare >= 0 OR (payment_type = 0 AND fare IS NOT NULL), false)    AS ok_fare
    FROM trips_cast
)
SELECT *,
       ok_zone AND ok_date AND ok_miles AND ok_minutes AND ok_fare AS is_valid
FROM flagged
