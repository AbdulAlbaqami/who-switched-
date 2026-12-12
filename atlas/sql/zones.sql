-- The zones reference for Atlas: one row per TLC taxi zone (1-265) with its toll-zone group.
-- Same rule as spark/sql/00_zones.sql (and analysis/sql/00_load.sql), read from the bucket's ref/ folder:
--   inside  = at least 90% of the zone's 2025 Uber/Lyft pickups paid the toll (D-004): 38 zones
--   border  = the 6 zones at 54-69% ("check on map"): outside the toll zone
--   outside = every other known zone
--   unknown = 264 ("Unknown") and 265 ("Outside of NYC")
SELECT CAST(z.LocationID AS INT) AS zone_id,
       z.Zone                    AS zone_name,
       z.Borough                 AS borough,
       z.service_zone            AS service_zone,
       CASE WHEN CAST(z.LocationID AS INT) NOT BETWEEN 1 AND 263 THEN 'unknown'
            WHEN t.label = 'inside'       THEN 'inside'
            WHEN t.label = 'check on map' THEN 'border'
            ELSE 'outside' END   AS toll_group
FROM read_csv('${bucket}/ref/taxi_zone_lookup.csv', header = true) z
LEFT JOIN read_csv('${bucket}/ref/toll_zone_list.csv', header = true) t
       ON CAST(t.pu_zone AS INT) = CAST(z.LocationID AS INT)
ORDER BY zone_id
