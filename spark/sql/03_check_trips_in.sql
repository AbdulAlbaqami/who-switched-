-- Check 1: trips in = the TLC's own counts.
-- Silver rows per raw file vs. the row count in each file's footer, read for all 112 files in the
-- Phase 1 notebook (outputs/monthly_trip_counts.csv, loaded as footer_counts).
-- An fhvhv file holds every high-volume company, so its silver rows are uber + lyft + other_hv.
-- Inputs: trips (silver), footer_counts.
WITH silver_rows AS (
    SELECT CASE WHEN service = 'yellow' THEN 'yellow' ELSE 'fhvhv' END AS source,
           file_month,
           count(*) AS silver_rows
    FROM trips
    GROUP BY 1, 2
), footer AS (
    SELECT 'yellow' AS source, month AS file_month, CAST(yellow AS BIGINT) AS footer_rows
    FROM footer_counts
    UNION ALL
    SELECT 'fhvhv', month, CAST(uber_lyft_all_hv AS BIGINT)
    FROM footer_counts
)
SELECT s.source, s.file_month, f.footer_rows, s.silver_rows,
       coalesce(s.silver_rows = f.footer_rows, false) AS ok
FROM silver_rows s
LEFT JOIN footer f ON f.source = s.source AND f.file_month = s.file_month
ORDER BY s.file_month, s.source
