-- Gold zone_month as written by the Spark job (spark/sql/06_gold_zone_month.sql): one row per pickup
-- zone (1-263) x month, each service's numbers in a map. map_entries turns the map into a list of
-- {key, value} pairs, which load_zone_month.py turns into one subdocument per service.
SELECT zone_id, zone_name, borough, toll_group, month, map_entries(services) AS services
FROM read_parquet('${bucket}/gold/zone_month/*.parquet')
ORDER BY zone_id, month
