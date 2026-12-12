-- Load check, gold side: per month x service, the documents and the summed counts in gold zone_month.
-- The Atlas side is mql/load_check.json over the loaded collection; load_zone_month.py compares the two.
SELECT month, s.key AS service,
       count(*)                     AS docs,
       sum(s.value.valid_trips)     AS valid_trips,
       sum(s.value.toll_trips)      AS toll_trips,
       sum(s.value.fee_paid_trips)  AS fee_paid_trips,
       sum(s.value.all_trips)       AS all_trips,
       sum(s.value.fee_sum)         AS fee_sum
FROM (SELECT month, unnest(map_entries(services)) AS s
      FROM read_parquet('${bucket}/gold/zone_month/*.parquet'))
GROUP BY ALL
ORDER BY month, service
