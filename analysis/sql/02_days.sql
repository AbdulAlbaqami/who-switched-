-- Dimension: days. One row per calendar day of the analysis window (2022-01-01 .. 2026-08-31), the
-- second dimension of the star schema next to zones. It carries the calendar,
-- the period around the toll (Jan 5, 2025) and the MTA's daily figures for that day, one column per
-- mode: the second source joins the TLC data here, on date.
-- MTA modes: Subway, Bus, LIRR, MNR (Metro-North), SIR (Staten Island Railway), AAR (Access-A-Ride),
-- BT (vehicles on MTA bridges and tunnels), CRZ Entries and CBD Entries (vehicles entering the
-- congestion relief zone, as the MTA counts them; from Jan 5, 2025 only).
CREATE OR REPLACE TABLE days AS
WITH calendar AS (
    SELECT CAST(d AS DATE) AS date
    FROM range(TIMESTAMP '2022-01-01', TIMESTAMP '2026-09-01', INTERVAL 1 DAY) AS r(d)
)
SELECT c.date,
       year(c.date)                     AS year,
       strftime(c.date, '%Y-%m')        AS month,
       dayname(c.date)                  AS weekday,
       isodow(c.date) >= 6              AS is_weekend,
       CASE WHEN c.date < DATE '2025-01-05' THEN 'before' ELSE 'after' END AS period,
       max(m.n) FILTER (WHERE m.mode = 'Subway')      AS subway_riders,
       max(m.n) FILTER (WHERE m.mode = 'Bus')         AS bus_riders,
       max(m.n) FILTER (WHERE m.mode = 'LIRR')        AS lirr_riders,
       max(m.n) FILTER (WHERE m.mode = 'MNR')         AS metro_north_riders,
       max(m.n) FILTER (WHERE m.mode = 'SIR')         AS sir_riders,
       max(m.n) FILTER (WHERE m.mode = 'AAR')         AS access_a_ride_trips,
       max(m.n) FILTER (WHERE m.mode = 'BT')          AS bridge_tunnel_vehicles,
       max(m.n) FILTER (WHERE m.mode = 'CRZ Entries') AS crz_vehicle_entries,
       max(m.n) FILTER (WHERE m.mode = 'CBD Entries') AS cbd_vehicle_entries
FROM calendar c
LEFT JOIN mta m ON m.date = c.date
GROUP BY ALL
ORDER BY c.date;
SELECT * FROM days ORDER BY date
