-- Gold: zone_month. One row per pickup zone x month, each service's numbers nested inside
-- (one MongoDB Atlas document per zone-month, step 10; Claude reads them over the MCP server).
-- Inputs: od_day, zones. Known pickup zones only (1-263).
-- Valid trips only (D-027), except all_trips, kept for the check against od_day.
-- toll_trips = valid trips that start or end in the toll zone (D-005).
-- Window function: the same month one year earlier, for the same zone and service. It uses RANGE on a
-- month number rather than LAG(12), so a missing month gives NULL instead of the wrong month.
WITH per_service AS (
    SELECT o.pu_zone    AS zone_id,
           o.file_month AS month,
           o.service,
           CAST(substr(o.file_month, 1, 4) AS INT) * 12 + CAST(substr(o.file_month, 6, 2) AS INT) AS month_no,
           sum(o.trips)          AS all_trips,
           sum(o.valid_trips)    AS valid_trips,
           sum(CASE WHEN pz.toll_group = 'inside' OR dz.toll_group = 'inside'
                    THEN o.valid_trips ELSE 0 END) AS toll_trips,
           sum(o.valid_fee_paid) AS fee_paid_trips,
           sum(o.valid_fee_sum)  AS fee_sum,
           sum(o.valid_fare_sum) AS fare_sum
    FROM od_day o
    LEFT JOIN zones pz ON pz.zone_id = o.pu_zone
    LEFT JOIN zones dz ON dz.zone_id = o.do_zone
    WHERE o.pu_zone BETWEEN 1 AND 263
    GROUP BY o.pu_zone, o.file_month, o.service
), with_last_year AS (
    SELECT *,
           max(valid_trips) OVER (PARTITION BY zone_id, service ORDER BY month_no
                                  RANGE BETWEEN 12 PRECEDING AND 12 PRECEDING) AS valid_trips_last_year,
           max(toll_trips)  OVER (PARTITION BY zone_id, service ORDER BY month_no
                                  RANGE BETWEEN 12 PRECEDING AND 12 PRECEDING) AS toll_trips_last_year
    FROM per_service
)
SELECT w.zone_id, z.zone_name, z.borough, z.toll_group, w.month,
       map_from_entries(collect_list(struct(
           w.service,
           named_struct('valid_trips',           w.valid_trips,
                        'toll_trips',            w.toll_trips,
                        'fee_paid_trips',        w.fee_paid_trips,
                        'fee_sum',               w.fee_sum,
                        'fare_sum',              w.fare_sum,
                        'valid_trips_last_year', w.valid_trips_last_year,
                        'toll_trips_last_year',  w.toll_trips_last_year,
                        'all_trips',             w.all_trips)))) AS services
FROM with_last_year w
JOIN zones z ON z.zone_id = w.zone_id
GROUP BY w.zone_id, z.zone_name, z.borough, z.toll_group, w.month
