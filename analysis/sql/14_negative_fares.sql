-- Yellow's negative-fare records per year by payment type, and how many have a positive "twin" (the same
-- vendor, pickup and dropoff time and zones, with the opposite fare: the trip a record reverses), from
-- the Spark checks job over every raw yellow record (spark/sql/14_yellow_twins.sql).
-- Refunds and corrections (types 2, 3, 4, 6) should mostly have a twin; Flex Fare trips (type 0) should not.
SELECT CAST(substr(file_month, 1, 4) AS INT) AS year,
       CASE WHEN payment_type = 0              THEN '0: Flex Fare trip'
            WHEN payment_type IN (2, 3, 4, 6)  THEN '2/3/4/6: cash, no charge, dispute, void'
            ELSE '1, 5 or missing: card, unknown' END AS payment_type,
       sum(negative_records)                           AS negative_records,
       sum(with_positive_twin)                         AS with_positive_twin,
       sum(with_positive_twin) / sum(negative_records) AS share_with_twin
FROM yellow_twins
GROUP BY ALL
ORDER BY 1, 2
