-- The second source joined to the TLC data on date (a join across sources): the days table (MTA daily
-- ridership and toll-zone vehicle entries, 02_days.sql) and each day's valid trips from zone_day, toll-zone
-- and other, Uber + Lyft and yellow. Then monthly averages per day, each indexed to the same calendar
-- month of 2024 (= 100) with a window function, so seasonality drops out.
-- Question: did toll-zone Uber/Lyft trips fall while subway and bus riders rose? The MTA counts are
-- systemwide (they cannot separate riders in the toll zone): context for the finding, not an estimate.
-- Statement 1 keeps the daily table (day_join) for the notebook; statement 2 returns the monthly table.
CREATE OR REPLACE TABLE day_join AS
SELECT d.*, t.toll_uber_lyft, t.toll_yellow, t.other_uber_lyft, t.other_yellow
FROM days d
LEFT JOIN (
    SELECT pickup_date,
           sum(valid_trips) FILTER (WHERE service IN ('uber', 'lyft') AND (pu_group = 'inside' OR do_group = 'inside'))     AS toll_uber_lyft,
           sum(valid_trips) FILTER (WHERE service = 'yellow' AND (pu_group = 'inside' OR do_group = 'inside'))              AS toll_yellow,
           sum(valid_trips) FILTER (WHERE service IN ('uber', 'lyft') AND NOT (pu_group = 'inside' OR do_group = 'inside')) AS other_uber_lyft,
           sum(valid_trips) FILTER (WHERE service = 'yellow' AND NOT (pu_group = 'inside' OR do_group = 'inside'))          AS other_yellow
    FROM zone_day
    WHERE service IN ('uber', 'lyft', 'yellow')
    GROUP BY pickup_date
) t ON t.pickup_date = d.date;

WITH monthly AS (
    SELECT month, year, substr(month, 6, 2) AS month_of_year, count(*) AS days,
           avg(subway_riders)       AS subway,
           avg(bus_riders)          AS bus,
           avg(crz_vehicle_entries) AS crz_vehicle_entries,
           avg(toll_uber_lyft)      AS toll_uber_lyft,
           avg(toll_yellow)         AS toll_yellow,
           avg(other_uber_lyft)     AS other_uber_lyft,
           avg(other_yellow)        AS other_yellow
    FROM day_join
    GROUP BY month, year
)
SELECT *,
       100 * subway         / max(CASE WHEN year = 2024 THEN subway END)         OVER (PARTITION BY month_of_year) AS subway_idx,
       100 * bus            / max(CASE WHEN year = 2024 THEN bus END)            OVER (PARTITION BY month_of_year) AS bus_idx,
       100 * toll_uber_lyft / max(CASE WHEN year = 2024 THEN toll_uber_lyft END) OVER (PARTITION BY month_of_year) AS toll_uber_lyft_idx,
       100 * toll_yellow    / max(CASE WHEN year = 2024 THEN toll_yellow END)    OVER (PARTITION BY month_of_year) AS toll_yellow_idx,
       100 * other_uber_lyft / max(CASE WHEN year = 2024 THEN other_uber_lyft END) OVER (PARTITION BY month_of_year) AS other_uber_lyft_idx
FROM monthly
ORDER BY month
