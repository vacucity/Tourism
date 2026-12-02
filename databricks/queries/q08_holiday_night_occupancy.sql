-- Q08 Holiday and weekend nights (spare)
-- Question:  Do weekends and holiday weekends fill the campgrounds, in summer and in the rest of the year?
-- Tables:    fact_park_day (camping_site_nights), dim_date (is_holiday, three_day_weekend, day_of_week), dim_park
-- Technique: LEAD over dim_date for the next day's holiday status; CASE typing of nights; a per-park-month
--            baseline joined back; pooled uplift as a ratio of sums; exact percentile() of the night-level ratios
-- Read it:   one row per park x season x night type. Uplift = the night's camping site-nights / the mean ordinary
--            Sun-Thu night of the same park and month (1.00 = no difference). Site-nights count Recreation.gov
--            reservations only.
--
-- Notes:
-- Grain of the result: park x season x night type. Source: fact_park_day.camping_site_nights (occupancy: a stay counts
-- once per night it occupies), 2015-01-01..2025-09-30 (NULL after the last published day, so those rows drop out).
-- dim_month has only monthly holiday counts; the holiday flags of dim_date type each night. Each night is compared
-- with the mean of the ordinary Sun-Thu nights of the same park and month, so the season, the year and the
-- campgrounds open that month cancel out. Park-months whose baseline is under 20 site-nights are left out (closures,
-- empty winter months). pooled_uplift = SUM(site-nights) / SUM(baseline): a ratio of sums, not a mean of ratios;
-- median, p10 and p90 are exact percentiles of the night-level ratios.
-- day_of_week: 1 = Sunday ... 6 = Friday, 7 = Saturday. Federal holidays here are the observed weekdays.
WITH cal AS (           -- each day with the holiday status of the next day
  SELECT d.date_key, d.month_key, d.month, d.day_of_week, d.is_holiday,
         LEAD(d.is_holiday)        OVER (ORDER BY d.date_key) AS next_is_holiday,
         LEAD(d.three_day_weekend) OVER (ORDER BY d.date_key) AS next_three_day_weekend
  FROM workspace.nps_tourism.dim_date AS d
),
nights AS (             -- the night that starts on each day, typed
  SELECT f.park_key, c.month_key,
         CASE WHEN c.month IN (6, 7, 8) THEN 'Jun-Aug' ELSE 'Sep-May' END AS season,
         CASE WHEN c.next_is_holiday = 1 AND c.next_three_day_weekend = 1 THEN '3 night before a long-weekend holiday'
              WHEN c.next_is_holiday = 1                                  THEN '4 night before a midweek holiday'
              WHEN c.day_of_week IN (6, 7)                                THEN '2 Fri or Sat night'
              WHEN c.is_holiday = 1                                       THEN '5 night of a holiday'
              ELSE '1 Sun-Thu night' END AS night_type,
         f.camping_site_nights AS site_nights
  FROM workspace.nps_tourism.fact_park_day AS f
  JOIN cal AS c
    ON c.date_key = f.date_key
  WHERE f.camping_site_nights IS NOT NULL
),
baseline AS (           -- the ordinary weeknight of each park-month
  SELECT park_key, month_key, AVG(site_nights) AS base_site_nights
  FROM nights
  WHERE night_type = '1 Sun-Thu night'
  GROUP BY park_key, month_key
  HAVING AVG(site_nights) >= 20
),
compared AS (
  SELECT n.park_key, n.season, n.night_type, n.site_nights, b.base_site_nights,
         n.site_nights / b.base_site_nights AS uplift
  FROM nights AS n
  JOIN baseline AS b
    ON b.park_key = n.park_key AND b.month_key = n.month_key
)
SELECT p.park_code, c.season, c.night_type,
       COUNT(*)                                                AS nights,
       ROUND(AVG(c.site_nights), 0)                            AS avg_site_nights,
       ROUND(SUM(c.site_nights) / SUM(c.base_site_nights), 2)  AS pooled_uplift,
       ROUND(percentile(c.uplift, 0.5), 2)                     AS median_uplift,
       ROUND(percentile(c.uplift, 0.1), 2)                     AS p10_uplift,
       ROUND(percentile(c.uplift, 0.9), 2)                     AS p90_uplift
FROM compared AS c
JOIN workspace.nps_tourism.dim_park AS p
  ON p.park_key = c.park_key
GROUP BY p.park_code, c.season, c.night_type
ORDER BY p.park_code, c.season, c.night_type
