-- Check 2: every layer holds the same trips.
-- Per service and file month: silver rows = od_day trips = zone_day trips, the same for valid trips,
-- the same for valid Flex Fare trips (D-045),
-- and zone_month = od_day for known pickup zones (zone_month leaves out pickup zones 264/265 and NULL).
-- Inputs: trips (silver), od_day, zone_day, zone_month.
WITH s AS (
    SELECT service, file_month, count(*) AS silver_trips, count_if(is_valid) AS silver_valid,
           count_if(is_valid AND payment_type = 0) AS silver_flex
    FROM trips GROUP BY service, file_month
), o AS (
    SELECT service, file_month,
           sum(trips)       AS od_trips,
           sum(valid_trips) AS od_valid,
           sum(valid_flex_trips) AS od_flex,
           sum(CASE WHEN pu_zone BETWEEN 1 AND 263 THEN trips ELSE 0 END) AS od_trips_known_pu
    FROM od_day GROUP BY service, file_month
), zd AS (
    SELECT service, file_month, sum(trips) AS zd_trips, sum(valid_trips) AS zd_valid,
           sum(valid_flex_trips) AS zd_flex
    FROM zone_day GROUP BY service, file_month
), zm AS (
    SELECT e.service, z.month AS file_month,
           sum(e.v.all_trips) AS zm_trips, sum(e.v.valid_trips) AS zm_valid
    FROM zone_month z
    LATERAL VIEW explode(z.services) e AS service, v
    GROUP BY e.service, z.month
)
SELECT s.service, s.file_month,
       s.silver_trips, o.od_trips, zd.zd_trips, o.od_trips_known_pu, zm.zm_trips,
       s.silver_valid, o.od_valid, zd.zd_valid, zm.zm_valid,
       s.silver_flex, o.od_flex, zd.zd_flex,
       coalesce(s.silver_trips = o.od_trips AND o.od_trips = zd.zd_trips
                AND o.od_trips_known_pu = zm.zm_trips
                AND s.silver_valid = o.od_valid AND o.od_valid = zd.zd_valid
                AND o.od_valid = zm.zm_valid
                AND s.silver_flex = o.od_flex AND o.od_flex = zd.zd_flex, false) AS ok
FROM s
LEFT JOIN o  ON o.service  = s.service AND o.file_month  = s.file_month
LEFT JOIN zd ON zd.service = s.service AND zd.file_month = s.file_month
LEFT JOIN zm ON zm.service = s.service AND zm.file_month = s.file_month
ORDER BY s.file_month, s.service
