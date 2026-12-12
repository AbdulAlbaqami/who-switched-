-- EDA histograms: how many trips fall in each bin of miles, minutes and fare, per service and year,
-- over every trip in silver (the charts in notebooks/02_analysis.ipynb).
-- Input: trips (silver). Bins: miles 0.5 wide up to 30, minutes 1 wide up to 90, fare 2 wide up to 120.
-- bin = the bin's lower edge; bin = the cap holds everything at or above it; bin = -1 holds values
-- below zero; bin NULL holds missing values. So the bins of one service x year x measure add up to
-- all its trips.
WITH long AS (
    SELECT service, CAST(substr(file_month, 1, 4) AS INT) AS year, measure, value,
           CASE measure WHEN 'miles' THEN 0.5 WHEN 'minutes' THEN 1.0 ELSE 2.0 END   AS width,
           CASE measure WHEN 'miles' THEN 30.0 WHEN 'minutes' THEN 90.0 ELSE 120.0 END AS cap
    FROM trips
    LATERAL VIEW stack(3, 'miles', miles, 'minutes', minutes, 'fare', fare) s AS measure, value
)
SELECT service, year, measure,
       CAST(CASE WHEN value IS NULL THEN NULL
                 WHEN value < 0     THEN -1
                 WHEN value >= cap  THEN cap
                 ELSE floor(value / width) * width END AS DOUBLE) AS bin,
       count(*) AS trips
FROM long
GROUP BY 1, 2, 3, 4
ORDER BY 1, 2, 3, 4
