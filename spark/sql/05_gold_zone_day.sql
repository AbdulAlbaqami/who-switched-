-- Gold: zone_day. One row per file month x day x service x pickup zone x dropoff group (D-028).
-- Inputs: od_day, zones.
-- The dropoff zone is replaced by its toll-zone group (inside / border / outside / unknown), which is
-- all the analysis needs: a toll-zone trip starts or ends inside (D-005), and the border group allows
-- the sensitivity check. Much smaller than od_day, so DuckDB on the laptop reads it directly.
-- zones is joined twice, once as the pickup zone and once as the dropoff zone (the star schema).
-- A zone missing from the lookup (or NULL) counts as unknown.
SELECT o.file_month,
       o.pickup_date,
       o.service,
       o.pu_zone,
       coalesce(pz.toll_group, 'unknown') AS pu_group,
       coalesce(dz.toll_group, 'unknown') AS do_group,
       sum(o.trips)          AS trips,
       sum(o.valid_trips)    AS valid_trips,
       sum(o.valid_flex_trips) AS valid_flex_trips,
       sum(o.fee_paid)       AS fee_paid,
       sum(o.valid_fee_paid) AS valid_fee_paid,
       sum(o.valid_fare_sum) AS valid_fare_sum,
       sum(o.valid_fee_sum)  AS valid_fee_sum
FROM od_day o
LEFT JOIN zones pz ON pz.zone_id = o.pu_zone
LEFT JOIN zones dz ON dz.zone_id = o.do_zone
GROUP BY o.file_month, o.pickup_date, o.service, o.pu_zone,
         coalesce(pz.toll_group, 'unknown'), coalesce(dz.toll_group, 'unknown')
