-- Dashboard dataset hour_of_day_pt: timed camping reservations per park and Pacific hour of the order
-- orders_pt is the orders_pt of q03_release_rush without lead_days (same joins, same filter), so the park totals
-- equal q03's timed_camping_reservations and pct_of_park at hour 7 equals q03's busiest_hour_pct.
-- Counts only, grouped by park and hour (at most 5 x 24 rows).
WITH orders_pt AS (
  SELECT f.park_key,
         convert_timezone('UTC', 'America/Los_Angeles',
                          make_timestamp_ntz(d.year, d.month, d.day_of_month, t.hour_utc, t.minute_utc, 0)) AS ordered_pt
  FROM workspace.nps_tourism.fact_reservation AS f
  JOIN workspace.nps_tourism.dim_date AS d ON d.date_key = f.order_date_key
  JOIN workspace.nps_tourism.dim_time_of_day AS t ON t.time_key = f.order_time_key
  WHERE f.family = 'camping'
),
hours AS (
  SELECT park_key, HOUR(ordered_pt) AS hour_pt, COUNT(*) AS reservations
  FROM orders_pt
  GROUP BY park_key, HOUR(ordered_pt)
)
SELECT p.park_code, h.hour_pt, lpad(CAST(h.hour_pt AS STRING), 2, '0') AS hour_label, h.reservations,
       ROUND(100 * h.reservations / NULLIF(SUM(h.reservations) OVER (PARTITION BY h.park_key), 0), 2) AS pct_of_park
FROM hours AS h
JOIN workspace.nps_tourism.dim_park AS p ON p.park_key = h.park_key
ORDER BY p.park_code, h.hour_pt
