-- Q05 Program mix
-- Question:  What is inside "all reservations"? The program mix per park and fiscal year, next to the visits.
-- Tables:    fact_reservation, dim_date (stay start; first day of the month for the visits), dim_facility,
--            fact_park_month, dim_park
-- Technique: drill-across through the conformed dim_date, each fact summed to park x fiscal year first; HAVING
--            COUNT(*) = 12 for whole years; COUNT_IF pivot of the program families; ROW_NUMBER over an aggregate
--            for the top non-camping facility; LAG over a named window; NULLIF on every division
-- Read it:   one row per park x fiscal year FY2016..FY2025. Compare reservations_change_pct with
--            visitors_change_pct, next to top_non_camping_program. Lottery, permit and ticket counts are
--            reservations, not visitors.
--
-- Notes:
-- Grain of the result: park x fiscal year (October to September), FY2016-FY2025: the fiscal years whose 12 months of
-- visits are all in dim_month and whose stays are all published (the last published day is 2025-09-30).
-- Drill-across: each fact is summed to park x fiscal year on its own, then the two are joined. dim_date gives the
-- fiscal year to both: to a reservation through its stay start date, to a month through the date of its first day.
-- Families are the FAMILY rule of 05 (inventory type and facility); other_programs = day-use sites, bus parking,
-- events, point-of-sale and other. top_non_camping_program: the facility (public Recreation.gov name, from
-- dim_facility) with the most non-camping reservations in that park and fiscal year.
-- Year-on-year changes are recomputed from the yearly sums with LAG.
WITH res_fy AS (
  SELECT f.park_key, sd.fiscal_year,
         COUNT(*)                                     AS all_reservations,
         COUNT_IF(f.family = 'camping')               AS camping,
         COUNT_IF(f.family = 'lottery')               AS lottery,
         COUNT_IF(f.family = 'permit')                AS permit,
         COUNT_IF(f.family = 'entry_ticket')          AS entry_ticket,
         COUNT_IF(f.family = 'activity_pass')         AS activity_pass,
         COUNT_IF(f.family NOT IN ('camping', 'lottery', 'permit', 'entry_ticket', 'activity_pass')) AS other_programs
  FROM workspace.nps_tourism.fact_reservation AS f
  JOIN workspace.nps_tourism.dim_date AS sd          -- dim_date as stay start date
    ON sd.date_key = f.start_date_key
  GROUP BY f.park_key, sd.fiscal_year
),
program_fy AS (         -- each non-camping facility per park x fiscal year, ranked by reservations
  SELECT f.park_key, sd.fiscal_year, fa.facility_name, COUNT(*) AS reservations,
         ROW_NUMBER() OVER (PARTITION BY f.park_key, sd.fiscal_year ORDER BY COUNT(*) DESC, fa.facility_key) AS rnk
  FROM workspace.nps_tourism.fact_reservation AS f
  JOIN workspace.nps_tourism.dim_date AS sd
    ON sd.date_key = f.start_date_key
  JOIN workspace.nps_tourism.dim_facility AS fa
    ON fa.facility_key = f.facility_key
  WHERE f.family <> 'camping'
  GROUP BY f.park_key, sd.fiscal_year, fa.facility_key, fa.facility_name
),
visits_fy AS (          -- visits per park x fiscal year; only years with all 12 months
  SELECT v.park_key, d.fiscal_year, SUM(v.visitors) AS visitors
  FROM workspace.nps_tourism.fact_park_month AS v
  JOIN workspace.nps_tourism.dim_date AS d           -- dim_date as the first day of the month
    ON d.date_key = v.month_key * 100 + 1
  GROUP BY v.park_key, d.fiscal_year
  HAVING COUNT(*) = 12
)
SELECT p.park_code, v.fiscal_year, v.visitors,
       r.all_reservations, r.camping, r.lottery, r.permit, r.entry_ticket, r.activity_pass, r.other_programs,
       ROUND(100 * (r.all_reservations - r.camping) / NULLIF(r.all_reservations, 0), 1)  AS non_camping_pct,
       ROUND(1000 * r.all_reservations / NULLIF(v.visitors, 0), 1)                       AS reservations_per_1000_visits,
       ROUND(1000 * r.camping / NULLIF(v.visitors, 0), 1)                                AS camping_per_1000_visits,
       ROUND(100 * (v.visitors - LAG(v.visitors) OVER w) / NULLIF(LAG(v.visitors) OVER w, 0), 1)                         AS visitors_change_pct,
       ROUND(100 * (r.all_reservations - LAG(r.all_reservations) OVER w) / NULLIF(LAG(r.all_reservations) OVER w, 0), 1) AS reservations_change_pct,
       ROUND(100 * (r.camping - LAG(r.camping) OVER w) / NULLIF(LAG(r.camping) OVER w, 0), 1)                            AS camping_change_pct,
       pr.facility_name                                                                  AS top_non_camping_program,
       pr.reservations                                                                   AS top_non_camping_reservations
FROM visits_fy AS v
JOIN res_fy AS r
  ON r.park_key = v.park_key AND r.fiscal_year = v.fiscal_year
LEFT JOIN program_fy AS pr
  ON pr.park_key = v.park_key AND pr.fiscal_year = v.fiscal_year AND pr.rnk = 1
JOIN workspace.nps_tourism.dim_park AS p
  ON p.park_key = v.park_key
WHERE v.fiscal_year <= 2025
WINDOW w AS (PARTITION BY v.park_key ORDER BY v.fiscal_year)
ORDER BY p.park_code, v.fiscal_year
