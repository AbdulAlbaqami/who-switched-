-- Parallel-trends check: the gap in taxi share between toll-zone and other trips, month by month, and
-- its straight-line trend over the 36 months before the toll (2022-01 .. 2024-12).
-- If the two groups moved in parallel before the toll, the slope is close to zero.
-- regr_slope / regr_intercept / regr_r2 fit gap = a + b * t by least squares (t = months since Jan 2022).
WITH gap AS (
    SELECT month,
           (CAST(substr(month, 1, 4) AS INT) - 2022) * 12 + CAST(substr(month, 6, 2) AS INT) - 1 AS t,
           max(taxi_share) FILTER (WHERE grp = 'toll-zone trips')
             - max(taxi_share) FILTER (WHERE grp = 'other trips') AS gap
    FROM monthly_share
    GROUP BY month
)
SELECT count(*)                        AS months,
       regr_slope(gap, t) * 12 * 100   AS slope_pts_per_year,
       regr_intercept(gap, t) * 100    AS intercept_pts,
       regr_r2(gap, t)                 AS r2,
       avg(gap) * 100                  AS mean_gap_pts,
       min(gap) * 100                  AS min_gap_pts,
       max(gap) * 100                  AS max_gap_pts
FROM gap
WHERE month <= '2024-12'
