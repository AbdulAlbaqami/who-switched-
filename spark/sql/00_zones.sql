-- Reference: zones. One row per TLC taxi zone (1-265) with its toll-zone group.
-- Inputs: zone_lookup (the TLC's taxi_zone_lookup.csv), toll_zone_list (outputs/toll_zone_list.csv).
--   inside  = at least 90% of the zone's 2025 Uber/Lyft pickups paid the toll (D-004): 38 zones
--   border  = the 6 zones at 54-69% ("check on map"); outside in the main analysis, dropped in the
--             sensitivity check
--   outside = every other known zone, including zones too small to be in the toll-zone list
--   unknown = 264 ("Unknown") and 265 ("Outside of NYC")
SELECT CAST(z.LocationID AS INT) AS zone_id,
       z.Borough                 AS borough,
       z.Zone                    AS zone_name,
       CASE WHEN CAST(z.LocationID AS INT) NOT BETWEEN 1 AND 263 THEN 'unknown'
            WHEN t.label = 'inside'       THEN 'inside'
            WHEN t.label = 'check on map' THEN 'border'
            ELSE 'outside' END   AS toll_group
FROM zone_lookup z
LEFT JOIN toll_zone_list t ON CAST(t.pu_zone AS INT) = CAST(z.LocationID AS INT)
