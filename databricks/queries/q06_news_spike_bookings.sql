-- Q06 News spikes and bookings
-- Question:  Are news spikes about a park followed by more bookings?
-- Tables:    fact_park_day, fact_gkg_file, fact_reservation, fact_news_match, dim_date, dim_park
-- Technique: drill-across at park x day, four facts each aggregated to that grain first (fact_gkg_file summed by
--            day, so records never count once per park); trailing 28-day mean and STDDEV_SAMP over ROWS frames in
--            named windows for a z-score rule; episode dedup with MAX() OVER; symmetric 7-day windows; UNION ALL;
--            exact percentile(); a null-model standard error
-- Read it:   one row per park x response. A day's ratio = orders in the 7 days after / in the 7 days before.
--            Compare spike_pct_up with ordinary_pct_up in units of se_pct_up. Descriptive: the thresholds were
--            set during exploration.
--
-- Notes:
-- Grain of the result: park x response (all reservations ordered, camping reservations ordered).
-- Spike: a day whose URL-rule matches per million GKG records are at least 4 standard deviations above the mean of
-- the 28 days before (at least 21 of them with an ok GKG file, so with a defined rate, 0 matches included), with
-- at least 10 URL-rule matches, and no such day in the 7 days before (the first day of an episode). Ordinary
-- day: no such day within 7 days on either side.
-- Response: reservations ordered in the 7 days after the day / in the 7 days before (one of each weekday on both
-- sides), by UTC order date, since the news day is the UTC day of the GDELT file. The ratio is used only when at least
-- 20 reservations were ordered in the 7 days before. Days 2015-04-01..2024-12-31, so both windows hold published orders.
-- se_pct_up: the standard error of the spike share if spikes behaved like ordinary days, 100 x sqrt(p (1 - p) / n).
-- Drill-across at park x day, each fact summed to that grain on its own first:
--   fact_park_day     URL-rule matches per park-day (the complete grid: a frame of 7 rows is 7 days)
--   fact_gkg_file     GKG records per day (no park: summed by day before the join, so never counted once per park)
--   fact_reservation  reservations per park and UTC order day
--   fact_news_match   mean tone per park-day (tone is non-additive: AVG)
-- Descriptive: the thresholds were set during exploration, not pre-registered.
WITH records_day AS (
  SELECT file_date_key AS date_key, SUM(records) AS records
  FROM workspace.nps_tourism.fact_gkg_file
  GROUP BY file_date_key
),
orders_day AS (
  SELECT park_key, order_date_key AS date_key, COUNT(*) AS orders, COUNT_IF(family = 'camping') AS camping_orders
  FROM workspace.nps_tourism.fact_reservation
  GROUP BY park_key, order_date_key
),
tone_day AS (
  SELECT park_key, file_date_key AS date_key, AVG(tone) AS avg_tone
  FROM workspace.nps_tourism.fact_news_match
  GROUP BY park_key, file_date_key
),
park_day AS (
  SELECT f.park_key, f.date_key, d.calendar_date, f.news_url,
         1e6 * f.news_url / NULLIF(r.records, 0) AS news_url_per_million,   -- NULL on the days without an ok file
         COALESCE(o.orders, 0)         AS orders,
         COALESCE(o.camping_orders, 0) AS camping_orders,
         t.avg_tone
  FROM workspace.nps_tourism.fact_park_day AS f
  JOIN workspace.nps_tourism.dim_date AS d
    ON d.date_key = f.date_key
  LEFT JOIN records_day AS r
    ON r.date_key = f.date_key
  LEFT JOIN orders_day AS o
    ON o.park_key = f.park_key AND o.date_key = f.date_key
  LEFT JOIN tone_day AS t
    ON t.park_key = f.park_key AND t.date_key = f.date_key
),
windowed AS (
  SELECT *,
         AVG(news_url_per_million)         OVER before28 AS mean_28d,
         STDDEV_SAMP(news_url_per_million) OVER before28 AS sd_28d,
         COUNT(news_url_per_million)       OVER before28 AS days_28d,
         SUM(orders)         OVER before7 AS orders_before,
         SUM(orders)         OVER after7  AS orders_after,
         SUM(camping_orders) OVER before7 AS camping_before,
         SUM(camping_orders) OVER after7  AS camping_after
  FROM park_day
  WINDOW before28 AS (PARTITION BY park_key ORDER BY date_key ROWS BETWEEN 28 PRECEDING AND 1 PRECEDING),
         before7  AS (PARTITION BY park_key ORDER BY date_key ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING),
         after7   AS (PARTITION BY park_key ORDER BY date_key ROWS BETWEEN 1 FOLLOWING AND 7 FOLLOWING)
),
flagged AS (
  SELECT *,
         CASE WHEN days_28d >= 21 AND news_url >= 10 AND sd_28d > 0
               AND news_url_per_million >= mean_28d + 4 * sd_28d THEN 1 ELSE 0 END AS above_4sd
  FROM windowed
),
classified AS (
  SELECT park_key, calendar_date, avg_tone, orders_before, orders_after, camping_before, camping_after,
         CASE WHEN above_4sd = 1
                   AND COALESCE(MAX(above_4sd) OVER (PARTITION BY park_key ORDER BY date_key
                                                     ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING), 0) = 0 THEN 'spike'
              WHEN COALESCE(MAX(above_4sd) OVER (PARTITION BY park_key ORDER BY date_key
                                                 ROWS BETWEEN 7 PRECEDING AND 7 FOLLOWING), 0) = 0 THEN 'ordinary'
         END AS day_class
  FROM flagged
),
responses AS (          -- one row per day and response
  SELECT park_key, day_class, avg_tone, 'all reservations' AS response,
         CASE WHEN orders_before >= 20 THEN orders_after / NULLIF(orders_before, 0) END AS ratio
  FROM classified
  WHERE day_class IS NOT NULL AND calendar_date BETWEEN DATE '2015-04-01' AND DATE '2024-12-31'
  UNION ALL
  SELECT park_key, day_class, avg_tone, 'camping reservations' AS response,
         CASE WHEN camping_before >= 20 THEN camping_after / NULLIF(camping_before, 0) END AS ratio
  FROM classified
  WHERE day_class IS NOT NULL AND calendar_date BETWEEN DATE '2015-04-01' AND DATE '2024-12-31'
),
by_class AS (
  SELECT park_key, response, day_class,
         COUNT(ratio)                                                    AS n_days,
         AVG(CASE WHEN ratio IS NOT NULL THEN avg_tone END)              AS avg_tone,
         percentile(ratio, 0.5)                                          AS median_ratio,
         AVG(CASE WHEN ratio > 1 THEN 1 WHEN ratio IS NOT NULL THEN 0 END) AS share_up
  FROM responses
  GROUP BY park_key, response, day_class
)
SELECT p.park_code, s.response,
       s.n_days                                                        AS spike_days,
       o.n_days                                                        AS ordinary_days,
       ROUND(s.avg_tone, 2)                                            AS spike_avg_tone,
       ROUND(o.avg_tone, 2)                                            AS ordinary_avg_tone,
       ROUND(s.median_ratio, 3)                                        AS spike_median_ratio,
       ROUND(o.median_ratio, 3)                                        AS ordinary_median_ratio,
       ROUND(100 * s.share_up, 1)                                      AS spike_pct_up,
       ROUND(100 * o.share_up, 1)                                      AS ordinary_pct_up,
       ROUND(100 * SQRT(o.share_up * (1 - o.share_up) / NULLIF(s.n_days, 0)), 1) AS se_pct_up
FROM by_class AS s
JOIN by_class AS o
  ON o.park_key = s.park_key AND o.response = s.response AND o.day_class = 'ordinary'
JOIN workspace.nps_tourism.dim_park AS p
  ON p.park_key = s.park_key
WHERE s.day_class = 'spike' AND s.n_days > 0
ORDER BY p.park_code, s.response
