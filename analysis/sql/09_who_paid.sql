-- Second question, part 2: who ended up paying the toll?
-- Valid trips charged the congestion relief zone fee (cbd_congestion_fee > 0) from the toll's first day,
-- Jan 5, 2025, to Aug 31, 2026: by service, by trip type and by pickup area. The per-trip fee is
-- 1.50 dollars for Uber/Lyft and 0.75 for taxis (outputs/fee_2025.csv).
-- Trip type: starts in the zone / ends in the zone (from outside) / neither. A fee-paying trip with both
-- ends outside the zone passed through it, or ends in a border zone. Under D-005 such trips count as
-- "other trips", so their share measures how much of the DiD's comparison group was itself charged.
-- One query, three breakdowns (GROUPING SETS): service x trip type, service x pickup area, service.
-- Note: a few trips picked up on Jan 1-4, 2025, before the toll began, already carry the fee; they are
-- outside this window (the notebook reconciles them with zone_month's fee totals).
WITH t AS (
    SELECT d.service,
           CASE WHEN d.pu_group = 'inside' THEN 'starts in the zone'
                WHEN d.do_group = 'inside' THEN 'ends in the zone'
                ELSE 'neither: passes through or border' END AS trip_type,
           CASE WHEN d.pu_group = 'inside'   THEN 'The toll zone itself'
                WHEN z.borough = 'Manhattan' THEN 'Manhattan, outside the zone'
                ELSE z.borough END                            AS area,
           d.valid_trips, d.valid_fee_paid, d.valid_fee_sum
    FROM zone_day d
    JOIN zones z ON z.zone_id = d.pu_zone
    WHERE d.pickup_date BETWEEN DATE '2025-01-05' AND DATE '2026-08-31'
      AND d.service IN ('uber', 'lyft', 'yellow')
      AND d.pu_group <> 'unknown'
)
SELECT CASE WHEN grouping(trip_type) = 0 THEN 'trip type'
            WHEN grouping(area) = 0      THEN 'pickup area' ELSE 'service' END AS breakdown,
       service, trip_type, area,
       sum(valid_trips)                                      AS valid_trips,
       sum(valid_fee_paid)                                   AS fee_paid_trips,
       sum(valid_fee_sum)                                    AS fees,
       sum(valid_fee_paid) / sum(valid_trips)                AS share_of_trips_paid,
       sum(valid_fee_sum) / nullif(sum(valid_fee_paid), 0)   AS fee_per_paying_trip
FROM t
GROUP BY GROUPING SETS ((service, trip_type), (service, area), (service))
ORDER BY breakdown, service, fees DESC
