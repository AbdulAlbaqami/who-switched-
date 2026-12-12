-- Ask it twice, the Spark SQL side (D-012): valid toll-zone trips per service, 2024 vs. 2025, counted
-- trip by trip from silver. The MQL side (atlas/) counts the same thing from the zone_month documents
-- in Atlas; the two must agree exactly. Then both are compared with the TLC's published figures for the
-- toll's first year (Uber/Lyft -4.5%, taxis +17%), which use their own definitions.
-- Same definition as zone_month's toll_trips (06_gold_zone_month.sql): valid trips (D-027, D-045),
-- known pickup zone, starting or ending in an inside zone (D-005), grouped by the file's month.
-- Inputs: trips (silver), zones.
-- Performance: the filters on service and file_month are partition filters, so Spark reads only those
-- folders of silver, and only the columns named here (run_checks.py prints the plan).
SELECT t.service,
       CAST(substr(t.file_month, 1, 4) AS INT) AS year,
       count(*)                                AS valid_trips,
       count_if(pz.toll_group = 'inside' OR dz.toll_group = 'inside') AS toll_trips
FROM trips t
LEFT JOIN zones pz ON pz.zone_id = t.pu_zone
LEFT JOIN zones dz ON dz.zone_id = t.do_zone
WHERE t.service IN ('uber', 'lyft', 'yellow')
  AND t.file_month BETWEEN '2024-01' AND '2025-12'
  AND t.is_valid
  AND t.pu_zone BETWEEN 1 AND 263
GROUP BY 1, 2
ORDER BY 1, 2
