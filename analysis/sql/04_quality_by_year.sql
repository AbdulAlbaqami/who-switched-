-- EDA, missing values and outliers: share of trips failing each quality rule, per service and year,
-- from the Spark job's quality profile over all 1.29B trips (spark/sql/08_quality_profile.sql).
-- A trip can fail several rules, so the fail_* shares can add up to more than invalid_share.
SELECT service,
       substr(file_month, 1, 4)              AS year,
       sum(trips)                            AS trips,
       sum(invalid_trips) / sum(trips)       AS invalid_share,
       sum(fail_zone)     / sum(trips)       AS fail_zone,
       sum(fail_date)     / sum(trips)       AS fail_date,
       sum(fail_miles)    / sum(trips)       AS fail_miles,
       sum(fail_minutes)  / sum(trips)       AS fail_minutes,
       sum(fail_fare)     / sum(trips)       AS fail_fare
FROM quality_profile
GROUP BY service, substr(file_month, 1, 4)
ORDER BY service, year
