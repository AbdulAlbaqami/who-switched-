-- Phase 1's first result (a 6-month sample), rebuilt from the full run's zone_day.
-- Same definitions as notebooks/01_eda.ipynb (cells 18, 20, 22): ALL trips (not only valid ones),
-- yellow / Uber / Lyft, both zones known, toll trip = starts or ends inside (D-005),
-- Jan 5 - Mar 31 of 2024 vs. 2025, and only the six TLC files the sample used
-- (a few trips with a pickup date in those weeks sit in another month's file; the sample never read them).
WITH t AS (
    SELECT CASE WHEN pu_group = 'inside' OR do_group = 'inside'
                THEN 'toll-zone trips' ELSE 'other trips' END AS grp,
           service,
           CASE WHEN pickup_date BETWEEN DATE '2024-01-05' AND DATE '2024-03-31' THEN 'before_2024'
                WHEN pickup_date BETWEEN DATE '2025-01-05' AND DATE '2025-03-31' THEN 'after_2025' END AS period,
           trips
    FROM zone_day
    WHERE service IN ('yellow', 'uber', 'lyft')
      AND pu_group <> 'unknown' AND do_group <> 'unknown'
      AND file_month IN ('2024-01', '2024-02', '2024-03', '2025-01', '2025-02', '2025-03')
)
SELECT grp, service,
       sum(trips) FILTER (WHERE period = 'before_2024') AS before_2024,
       sum(trips) FILTER (WHERE period = 'after_2025')  AS after_2025
FROM t
WHERE period IS NOT NULL
GROUP BY grp, service
ORDER BY grp DESC, service
