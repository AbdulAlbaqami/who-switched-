-- Difference-in-differences on taxi share: the 2x2 table (group x period) for one definition.
-- Taxi share = yellow / (yellow + Uber + Lyft). The DiD = the change in the toll zone minus the change
-- for other trips (computed from this table by the notebook).
-- Placeholders, filled in per row of the sensitivity table (D-042):
--   ${measure}            valid_trips (main, D-027) or trips (all trips, Phase 1's measure)
--   ${b_start} ${b_end}   the period before;  ${a_start} ${a_end}  the period after
--   ${extra}              an extra filter: TRUE, or one that leaves out border or unknown zones
SELECT CASE WHEN pu_group = 'inside' OR do_group = 'inside'
            THEN 'toll-zone trips' ELSE 'other trips' END AS grp,
       CASE WHEN pickup_date <= DATE '${b_end}' THEN 'before' ELSE 'after' END AS period,
       sum(${measure}) FILTER (WHERE service = 'yellow') AS yellow,
       sum(${measure}) FILTER (WHERE service = 'uber')   AS uber,
       sum(${measure}) FILTER (WHERE service = 'lyft')   AS lyft,
       sum(${measure})                                   AS total,
       sum(${measure}) FILTER (WHERE service = 'yellow') / sum(${measure}) AS taxi_share,
       count(DISTINCT pickup_date)                       AS days
FROM zone_day
WHERE (pickup_date BETWEEN DATE '${b_start}' AND DATE '${b_end}'
       OR pickup_date BETWEEN DATE '${a_start}' AND DATE '${a_end}')
  AND service IN ('yellow', 'uber', 'lyft')
  AND (${extra})
GROUP BY ALL
ORDER BY grp DESC, period DESC
