-- Gold: od_day. One row per file month x day x service x pickup zone x dropoff zone (the fact table).
-- Input: trips (silver).
-- trips counts every trip and is used only for checks. The valid_* columns count only trips that pass
-- all five rules (D-027); every analysis uses them. valid_flex_trips = the valid yellow Flex Fare trips
-- among them (app-booked, upfront-priced; D-045), for the DiD row that leaves them out.
-- The flag counts use the Phase 1 notebook's exact definitions, so the table can be checked row for
-- row against the notebook's od_day (spark/check_against_notebook.py).
SELECT service, file_month, pickup_date, pu_zone, do_zone,
       count(*)                                                    AS trips,
       count_if(is_valid)                                          AS valid_trips,
       count_if(is_valid AND payment_type = 0)                     AS valid_flex_trips,
       count_if(date_format(pickup_date, 'yyyy-MM') <> file_month) AS date_outside_file_month,
       count_if(miles IS NULL OR miles <= 0)                       AS miles_zero_or_missing,
       count_if(miles > 100)                                       AS miles_over_100,
       count_if(minutes IS NULL OR minutes <= 0)                   AS minutes_zero_or_neg,
       count_if(minutes > 180)                                     AS minutes_over_180,
       count_if(fare < 0)                                          AS fare_negative,
       count_if(fare IS NULL)                                      AS fare_missing,
       count_if(cbd_fee IS NULL)                                   AS fee_missing,
       count_if(cbd_fee > 0)                                       AS fee_paid,
       count_if(cbd_fee = 0.75)                                    AS fee_075,
       count_if(cbd_fee = 1.5)                                     AS fee_150,
       count_if(cbd_fee > 0 AND cbd_fee NOT IN (0.75, 1.5))        AS fee_other_value,
       sum(fare)                                                   AS fare_sum,
       sum(cbd_fee)                                                AS fee_sum,
       count_if(is_valid AND cbd_fee > 0)                          AS valid_fee_paid,
       sum(CASE WHEN is_valid THEN fare END)                       AS valid_fare_sum,
       sum(CASE WHEN is_valid THEN cbd_fee END)                    AS valid_fee_sum
FROM trips
GROUP BY service, file_month, pickup_date, pu_zone, do_zone
