-- Parallel trends: taxi share of valid trips per month, for toll-zone trips and for other trips.
-- Toll trip = starts or ends in an inside zone, in every year (D-005); valid trips only (D-027).
-- Taxi share = yellow / (yellow + Uber + Lyft). January 2025 includes Jan 1-4, before the toll.
CREATE OR REPLACE TABLE monthly_share AS
WITH m AS (
    SELECT strftime(pickup_date, '%Y-%m') AS month,
           CASE WHEN pu_group = 'inside' OR do_group = 'inside'
                THEN 'toll-zone trips' ELSE 'other trips' END AS grp,
           sum(valid_trips) FILTER (WHERE service = 'yellow') AS yellow,
           sum(valid_trips) FILTER (WHERE service = 'uber')   AS uber,
           sum(valid_trips) FILTER (WHERE service = 'lyft')   AS lyft,
           sum(valid_trips)                                   AS total
    FROM zone_day
    WHERE valid_trips > 0
    GROUP BY ALL
)
SELECT month, grp, yellow, uber, lyft, total, yellow / total AS taxi_share
FROM m;
SELECT * FROM monthly_share ORDER BY month, grp DESC
