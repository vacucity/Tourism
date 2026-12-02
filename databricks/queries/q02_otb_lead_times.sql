-- Q02 On-the-books lead times
-- Question:  How far ahead do camping reservations anticipate a month's visits?
-- Tables:    fact_reservation, dim_date (stay start), fact_park_month_reservations, fact_park_month, dim_month,
--            dim_park
-- Technique: inline VALUES table of cut-offs; aggregate first (park x month x days before day 1), then CROSS JOIN
--            and conditional SUM; drill-across onto the complete 660-row monthly grid; LAG(..., 12) over a named
--            window; calendar-month deviations with AVG() OVER; CORR
-- Read it:   one row per park x cut-off (0, 30, ..., 150 days before day 1 of the stay month).
--            share_of_day1_book = the part of the day-1 book already in at the cut-off. The three correlations go
--            from naive (raw, seasonal) to strict (against the same month a year earlier). For independent months,
--            |r| below about 0.19 (110 months) or 0.30 (43 months) cannot be told from 0.
--
-- Notes:
-- For each park and each cut-off N = 0, 30, ..., 150 days before day 1 of the stay month: the camping reservations
-- already on the books at that cut-off (ordered before 00:00 UTC on day 1 minus N days), against the month's visits.
-- N = 0 is camping_otb of fact_park_month_reservations, the signal of the A2 forecast test.
-- Three correlations, from naive to strict:
--   corr_raw:            log visits against bookings as they are. Summer is busy for both, so it is high everywhere.
--   corr_vs_usual_month: both minus the park's mean for the same calendar month (log visits; bookings in thousands),
--                        the "usual" of A2: more booked than usual for this calendar month, more visits than usual?
--   corr_vs_last_year:   both minus the same month a year earlier (12-month change): removes the multi-year level.
-- Sample: complete months (otb_complete = 1: GRCA, GRSM, YOSE, ZION 2015-10..2025-09, YELL 2022-03..2025-09) without
-- the 2020-03..2020-12 closure window that A2 left out (for the 12-month change, neither month may be in it).
-- In-sample and descriptive: A2 is the held-out test.
WITH cutoffs AS (
  SELECT * FROM (VALUES (0), (30), (60), (90), (120), (150)) AS t(days_before)
),
camping AS (            -- one row per camping reservation: its stay month and the days from its order to day 1
  SELECT f.park_key,
         d.month_key,
         f.lead_days - (d.day_of_month - 1) AS days_before_day1   -- = day 1 of the stay month - UTC order date
  FROM workspace.nps_tourism.fact_reservation AS f
  JOIN workspace.nps_tourism.dim_date AS d
    ON d.date_key = f.start_date_key
  WHERE f.family = 'camping'
),
lead_histogram AS (     -- aggregate first: park x month x days before day 1 (a few hundred thousand rows)
  SELECT park_key, month_key, days_before_day1, COUNT(*) AS stays
  FROM camping
  GROUP BY park_key, month_key, days_before_day1
),
on_books AS (           -- park x month x cut-off: ordered more than N days before day 1
  SELECT h.park_key, h.month_key, k.days_before,
         SUM(CASE WHEN h.days_before_day1 > k.days_before THEN h.stays ELSE 0 END) AS otb
  FROM lead_histogram AS h
  CROSS JOIN cutoffs AS k
  GROUP BY h.park_key, h.month_key, k.days_before
),
grid AS (               -- drill-across at park x month: visits and completeness from the monthly facts, all 660 rows
  SELECT r.park_key, r.month_key, m.month, m.month_seq, k.days_before, r.otb_complete,
         v.visitors,
         COALESCE(o.otb, 0) / 1e3  AS otb_k,
         r.camping_otb / 1e3       AS otb_day1_k
  FROM workspace.nps_tourism.fact_park_month_reservations AS r
  JOIN workspace.nps_tourism.fact_park_month AS v
    ON v.park_key = r.park_key AND v.month_key = r.month_key
  JOIN workspace.nps_tourism.dim_month AS m
    ON m.month_key = r.month_key
  CROSS JOIN cutoffs AS k
  LEFT JOIN on_books AS o
    ON o.park_key = r.park_key AND o.month_key = r.month_key AND o.days_before = k.days_before
),
changes AS (            -- the same month a year earlier; the grid has every month, so LAG 12 rows = 12 months
  SELECT *,
         LAG(visitors, 12)     OVER w AS visitors_ly,
         LAG(otb_k, 12)        OVER w AS otb_k_ly,
         LAG(otb_complete, 12) OVER w AS complete_ly,
         LAG(month_key, 12)    OVER w AS month_key_ly
  FROM grid
  WINDOW w AS (PARTITION BY park_key, days_before ORDER BY month_seq)
),
in_sample AS (
  SELECT *, LN(visitors) AS ln_visitors
  FROM changes
  WHERE otb_complete = 1
    AND month_key NOT BETWEEN 202003 AND 202012
    AND visitors > 0
),
deviations AS (
  SELECT park_key, days_before, ln_visitors, otb_k, otb_day1_k,
         ln_visitors - AVG(ln_visitors) OVER u AS visits_vs_usual,
         otb_k       - AVG(otb_k)       OVER u AS otb_vs_usual,
         CASE WHEN complete_ly = 1 AND visitors_ly > 0 AND month_key_ly NOT BETWEEN 202003 AND 202012
              THEN ln_visitors - LN(visitors_ly) END AS visits_vs_ly,
         CASE WHEN complete_ly = 1 AND visitors_ly > 0 AND month_key_ly NOT BETWEEN 202003 AND 202012
              THEN otb_k - otb_k_ly END AS otb_vs_ly
  FROM in_sample
  WINDOW u AS (PARTITION BY park_key, days_before, month)
)
SELECT p.park_code,
       d.days_before                                          AS days_before_day1,
       ROUND(SUM(d.otb_k) / NULLIF(SUM(d.otb_day1_k), 0), 3)  AS share_of_day1_book,
       COUNT(*)                                               AS months,
       ROUND(CORR(d.ln_visitors, d.otb_k), 3)                 AS corr_raw,
       ROUND(CORR(d.visits_vs_usual, d.otb_vs_usual), 3)      AS corr_vs_usual_month,
       COUNT(d.visits_vs_ly)                                  AS months_vs_last_year,
       ROUND(CORR(d.visits_vs_ly, d.otb_vs_ly), 3)            AS corr_vs_last_year
FROM deviations AS d
JOIN workspace.nps_tourism.dim_park AS p
  ON p.park_key = d.park_key
GROUP BY p.park_code, d.days_before
ORDER BY p.park_code, d.days_before
