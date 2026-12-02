-- Q07 Signal comparison
-- Question:  Once seasonality is removed, which signal moves with visits, and how much does news add to bookings?
-- Tables:    fact_park_month, fact_park_month_reservations, fact_park_day (rolled up to the month),
--            fact_month_gkg, dim_date, dim_month, dim_park
-- Technique: drill-across at park x month (days summed to months through dim_date.month_key first; the GDELT
--            denominator joined by month only); LAG; calendar-month deviations over a named window; CORR;
--            REGR_SLOPE and REGR_INTERCEPT as window functions; POWER
-- Read it:   one row per park. corr_* = correlation of deseasonalized log visits with each deseasonalized signal;
--            the first three signals are known before the month starts, the last two only afterwards.
--            r2_bookings = share of that variation explained by bookings at day 1; r2_added_by_news = what last
--            month's news adds to it.
--
-- Notes:
-- Drill-across at park x month, each fact aggregated to that grain first:
--   fact_park_month              visits, search_index (Google Trends, scaled within the park: compared within it only)
--   fact_park_month_reservations camping_otb (on the books at 00:00 UTC on day 1) and otb_complete
--   fact_park_day -> month       camping_site_nights (occupancy) and news_url (URL-rule matches), days summed to months
--   fact_month_gkg               records, the denominator of news per million; one row per month and no park, so it
--                                joins each park-month once and is never summed over parks.
-- Every signal and log visits are taken minus the park's mean for the same calendar month (the A2 "usual").
-- Known before the month starts: bookings at day 1, last month's news, last month's search interest.
-- Known only afterwards: site-nights and news of the month itself (shown for contrast).
-- r2_added_by_news: how much last month's news adds to bookings = the squared correlation of visits with the part of
-- news that bookings do not explain (residual of a per-park regression of news on bookings), which equals the gain in
-- R^2 from adding news to a regression of visits on bookings. In-sample and descriptive.
-- Sample: complete months (otb_complete = 1) without 2020-03..2020-12, visitors > 0, news not NULL.
WITH day_to_month AS (
  SELECT f.park_key, d.month_key,
         SUM(f.camping_site_nights) AS site_nights,
         SUM(f.news_url)            AS news_url
  FROM workspace.nps_tourism.fact_park_day AS f
  JOIN workspace.nps_tourism.dim_date AS d
    ON d.date_key = f.date_key
  GROUP BY f.park_key, d.month_key
),
monthly AS (
  SELECT v.park_key, v.month_key, m.month, m.month_seq, v.visitors, v.search_index, r.otb_complete,
         r.camping_otb / 1e3                       AS otb_k,
         dm.site_nights / 1e3                      AS site_nights_k,
         1e6 * dm.news_url / NULLIF(g.records, 0)  AS news_ppm
  FROM workspace.nps_tourism.fact_park_month AS v
  JOIN workspace.nps_tourism.dim_month AS m
    ON m.month_key = v.month_key
  JOIN workspace.nps_tourism.fact_park_month_reservations AS r
    ON r.park_key = v.park_key AND r.month_key = v.month_key
  JOIN day_to_month AS dm
    ON dm.park_key = v.park_key AND dm.month_key = v.month_key
  JOIN workspace.nps_tourism.fact_month_gkg AS g
    ON g.month_key = v.month_key
),
lagged AS (             -- last month's news and search interest; all 132 months are present, so LAG 1 = month - 1
  SELECT *,
         LAG(news_ppm)     OVER (PARTITION BY park_key ORDER BY month_seq) AS news_ppm_prev,
         LAG(search_index) OVER (PARTITION BY park_key ORDER BY month_seq) AS search_prev
  FROM monthly
),
in_sample AS (
  SELECT * FROM lagged
  WHERE otb_complete = 1
    AND month_key NOT BETWEEN 202003 AND 202012
    AND visitors > 0
    AND news_ppm IS NOT NULL AND news_ppm_prev IS NOT NULL
),
deviations AS (         -- minus the park's mean for the same calendar month
  SELECT park_key,
         LN(visitors)  - AVG(LN(visitors))  OVER u AS visits_dev,
         otb_k         - AVG(otb_k)         OVER u AS otb_dev,
         news_ppm_prev - AVG(news_ppm_prev) OVER u AS news_prev_dev,
         search_prev   - AVG(search_prev)   OVER u AS search_prev_dev,
         site_nights_k - AVG(site_nights_k) OVER u AS nights_dev,
         news_ppm      - AVG(news_ppm)      OVER u AS news_same_dev
  FROM in_sample
  WINDOW u AS (PARTITION BY park_key, month)
),
news_net AS (           -- last month's news minus what bookings already predict of it, per park
  SELECT *,
         news_prev_dev - (REGR_SLOPE(news_prev_dev, otb_dev)     OVER (PARTITION BY park_key) * otb_dev
                          + REGR_INTERCEPT(news_prev_dev, otb_dev) OVER (PARTITION BY park_key)) AS news_prev_net
  FROM deviations
)
SELECT p.park_code,
       COUNT(*)                                                 AS months,
       ROUND(CORR(n.visits_dev, n.otb_dev), 3)                  AS corr_bookings_day1,
       ROUND(CORR(n.visits_dev, n.news_prev_dev), 3)            AS corr_news_prev_month,
       ROUND(CORR(n.visits_dev, n.search_prev_dev), 3)          AS corr_search_prev_month,
       ROUND(CORR(n.visits_dev, n.nights_dev), 3)               AS corr_site_nights_same_month,
       ROUND(CORR(n.visits_dev, n.news_same_dev), 3)            AS corr_news_same_month,
       ROUND(POWER(CORR(n.visits_dev, n.otb_dev), 2), 3)        AS r2_bookings,
       ROUND(POWER(CORR(n.visits_dev, n.news_prev_net), 2), 3)  AS r2_added_by_news
FROM news_net AS n
JOIN workspace.nps_tourism.dim_park AS p
  ON p.park_key = n.park_key
GROUP BY p.park_code
ORDER BY p.park_code
