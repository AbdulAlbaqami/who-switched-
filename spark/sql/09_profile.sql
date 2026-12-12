-- EDA profile: the shape, missing values, distribution and outliers of the three trip measures, over
-- every trip in silver (1.29 billion), per service and year (D-041, D-045). All trips, valid or not:
-- the point is to see what the five quality rules catch.
-- Input: trips (silver). One row per service x year (of the file month) x measure.
-- stack() turns the three measure columns into rows, so silver is read once.
-- Percentiles are approximate: percentile_approx with accuracy 10000 (rank error about 1/10000 of rows).
-- below_rule = values the rule rejects at the low end (miles or minutes <= 0, fare < 0);
-- above_rule = values above the rule's limit (miles > 100, minutes > 180; fare has no upper limit).
WITH long AS (
    SELECT service, CAST(substr(file_month, 1, 4) AS INT) AS year, measure, value
    FROM trips
    LATERAL VIEW stack(3, 'miles', miles, 'minutes', minutes, 'fare', fare) s AS measure, value
), agg AS (
    SELECT service, year, measure,
           count(*)                AS trips,
           count_if(value IS NULL) AS missing,
           min(value)              AS min_value,
           percentile_approx(value, array(0.01, 0.05, 0.25, 0.5, 0.75, 0.95, 0.99), 10000) AS p,
           max(value)              AS max_value,
           avg(value)              AS mean_value,
           count_if(CASE WHEN measure = 'fare' THEN value < 0 ELSE value <= 0 END) AS below_rule,
           count_if(CASE WHEN measure = 'miles'   THEN value > 100
                         WHEN measure = 'minutes' THEN value > 180
                         ELSE false END)                                         AS above_rule
    FROM long
    GROUP BY service, year, measure
)
SELECT service, year, measure, trips, missing, min_value,
       p[0] AS p01, p[1] AS p05, p[2] AS p25, p[3] AS p50, p[4] AS p75, p[5] AS p95, p[6] AS p99,
       max_value, mean_value, below_rule, above_rule
FROM agg
ORDER BY service, year, measure
