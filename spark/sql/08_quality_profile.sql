-- Quality profile: per service and file month, how many trips fail each rule (D-027).
-- Input: trips (silver). Over the full window this is the EDA's quality chart (step 9): if the share
-- of invalid trips jumped in January 2025, the difference-in-differences would be biased.
-- A trip can fail several rules, so the fail_* columns can add up to more than invalid_trips.
SELECT service, file_month,
       count(*)                   AS trips,
       count_if(is_valid)         AS valid_trips,
       count_if(NOT is_valid)     AS invalid_trips,
       count_if(NOT ok_zone)      AS fail_zone,
       count_if(NOT ok_date)      AS fail_date,
       count_if(NOT ok_miles)     AS fail_miles,
       count_if(NOT ok_minutes)   AS fail_minutes,
       count_if(NOT ok_fare)      AS fail_fare,
       round(count_if(NOT is_valid) / count(*), 5) AS invalid_share
FROM trips
GROUP BY service, file_month
ORDER BY file_month, service
