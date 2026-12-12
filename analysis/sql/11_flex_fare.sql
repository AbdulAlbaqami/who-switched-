-- Yellow's negative fares and Flex Fare trips (D-044, D-045), per month and toll group, from the payment
-- table the Spark checks job built over every raw yellow record (spark/sql/13_yellow_payment.sql).
--   valid_trips      valid under the current fare rule: fare >= 0, or a Flex Fare trip (payment_type 0)
--                    with a fare recorded; plus the four other rules. Must equal silver's valid yellow trips.
--   valid_old_rule   valid under the first fare rule (fare >= 0 only), used until session 5.
--   flex_trips       valid Flex Fare trips: app-booked, upfront-priced taxi trips (TLC data dictionary).
--   reversals        negative-fare records paid by cash, no charge, dispute or void (types 2, 3, 4, 6):
--                    refunds and corrections, correctly invalid.
SELECT file_month, grp,
       sum(records)                                                                       AS records,
       sum(records) FILTER (WHERE other_rules_ok AND (fare_sign IN ('zero', 'positive')
                                   OR (payment_type = 0 AND fare_sign = 'negative')))     AS valid_trips,
       sum(records) FILTER (WHERE other_rules_ok AND fare_sign IN ('zero', 'positive'))   AS valid_old_rule,
       sum(records) FILTER (WHERE other_rules_ok AND payment_type = 0
                                   AND fare_sign <> 'missing')                            AS flex_trips,
       sum(records) FILTER (WHERE payment_type = 0 AND fare_sign = 'negative')            AS flex_negative_fare,
       sum(records) FILTER (WHERE payment_type IN (2, 3, 4, 6) AND fare_sign = 'negative') AS reversals,
       sum(records) FILTER (WHERE fare_sign = 'negative')                                 AS negative_fare
FROM yellow_payment
GROUP BY file_month, grp
ORDER BY file_month, grp
