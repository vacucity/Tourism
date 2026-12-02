-- Q04 Lead-time percentiles
-- Question:  How far ahead are campsites booked, and did it change after 2020?
-- Tables:    fact_reservation, dim_date (stay start, fiscal_year), fact_park_month_reservations (otb_complete),
--            dim_park
-- Technique: exact percentile() at 0.10, 0.25, 0.50, 0.75 and 0.90 of a non-additive measure; drill-across to the
--            monthly fact on its unique park x month key as a completeness filter (no fan-out); COUNT_IF shares;
--            SUM of a 0/1 flag
-- Read it:   one row per park x fiscal year of the stay, complete months only (YELL from 2022-03). Lead days =
--            stay start date - UTC order date. share_on_books_day1 = the part of the stays that the day-1 signal of
--            the A2 forecast test (camping_otb) sees.
--
-- Notes:
-- Exact percentiles of lead_days (stay start date - UTC order date) of camping stays, by park and fiscal year of the
-- stay (October to September: dim_date.fiscal_year in its stay-start role). lead_days is non-additive: percentiles,
-- never sums. percentile() is exact (linear interpolation), not percentile_approx, so other engines give the same.
-- Stays in complete months only: a drill-across to fact_park_month_reservations through park_key and the stay's
-- month_key keeps the months with otb_complete = 1, so no booking made before the files begin is missing.
-- share_on_books_day1 = SUM(is_otb) / stays: the part of the month's camping stays that the A2 signal sees.
WITH stays AS (
  SELECT f.park_key, d.fiscal_year, f.lead_days, f.is_otb
  FROM workspace.nps_tourism.fact_reservation AS f
  JOIN workspace.nps_tourism.dim_date AS d
    ON d.date_key = f.start_date_key
  JOIN workspace.nps_tourism.fact_park_month_reservations AS r     -- one row per park x month: no fan-out
    ON r.park_key = f.park_key AND r.month_key = d.month_key
  WHERE f.family = 'camping'
    AND r.otb_complete = 1
)
SELECT p.park_code,
       s.fiscal_year,
       COUNT(*)                                           AS camping_stays,
       percentile(s.lead_days, 0.10)                      AS p10_lead_days,
       percentile(s.lead_days, 0.25)                      AS p25_lead_days,
       percentile(s.lead_days, 0.50)                      AS median_lead_days,
       percentile(s.lead_days, 0.75)                      AS p75_lead_days,
       percentile(s.lead_days, 0.90)                      AS p90_lead_days,
       ROUND(SUM(s.is_otb) / COUNT(*), 3)                 AS share_on_books_day1,
       ROUND(COUNT_IF(s.lead_days <= 7) / COUNT(*), 3)    AS share_booked_within_7_days,
       ROUND(COUNT_IF(s.lead_days >= 120) / COUNT(*), 3)  AS share_booked_120_days_plus
FROM stays AS s
JOIN workspace.nps_tourism.dim_park AS p
  ON p.park_key = s.park_key
GROUP BY p.park_code, s.fiscal_year
ORDER BY p.park_code, s.fiscal_year
