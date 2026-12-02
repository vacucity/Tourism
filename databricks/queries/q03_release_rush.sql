-- Q03 The release rush
-- Question:  When are campsites booked? On one clock (Pacific time), per park: the busiest hour of the day, the
--            busiest hour of the month, how concentrated each is, and how far ahead the busiest hour books.
-- Tables:    fact_reservation, dim_date (order date), dim_time_of_day (UTC 15-minute slot), dim_park
-- Technique: role-playing dim_date; the UTC instant rebuilt with make_timestamp_ntz and converted with
--            convert_timezone (TIMESTAMP_NTZ, so the session time zone plays no part); two-level aggregation with
--            ROW_NUMBER to pick the busiest hour and cells from the data; windowed SUM; COUNT_IF; exact percentile()
-- Read it:   one row per park. The *_pct columns are shares of the park's timed camping reservations (FY2018+
--            files). A cell is one day of the month x one hour: compare busiest_cell_pct with second_cell_pct, and
--            the median lead days of the busiest hour of the day (any day of the month) with those of the
--            other hours.
--
-- Notes:
-- Camping reservations of the fiscal-year files with order times (FY2018..FY2025; order_time_key is NULL in
-- FY2015-FY2017, and the inner join to dim_time_of_day leaves those rows out). The order instant is rebuilt in UTC
-- from the order date (dim_date in its order role) and the 15-minute UTC slot (dim_time_of_day), then converted to
-- Pacific time with daylight saving: convert_timezone on a TIMESTAMP_NTZ, so the session time zone plays no part.
-- One clock for all five parks, so the hours compare across parks; 07:00 PT is 10:00 ET all year (both zones change
-- to daylight time on the same dates). Pacific offsets are whole hours, so a 15-minute slot never straddles an hour.
-- Per park:
--   busiest hour of the day   (any day of the month) and its share of the park's timed camping reservations;
--   busiest hour of the month (day of month x hour), its share, the share in its first 15 minutes, and the share of
--                             the second-busiest hour of the month (a monthly release puts one cell far ahead);
--   median lead_days (exact percentile; lead_days is non-additive) inside and outside the busiest hour of the day.
-- Counts only: no reservation is listed.
WITH orders_pt AS (
  SELECT f.park_key,
         f.lead_days,
         convert_timezone('UTC', 'America/Los_Angeles',
                          make_timestamp_ntz(d.year, d.month, d.day_of_month, t.hour_utc, t.minute_utc, 0)) AS ordered_pt
  FROM workspace.nps_tourism.fact_reservation AS f
  JOIN workspace.nps_tourism.dim_date AS d          -- dim_date as order date (UTC)
    ON d.date_key = f.order_date_key
  JOIN workspace.nps_tourism.dim_time_of_day AS t   -- UTC 15-minute slot; drops the untimed FY2015-FY2017 rows
    ON t.time_key = f.order_time_key
  WHERE f.family = 'camping'
),
cells AS (              -- park x Pacific day of month x Pacific hour
  SELECT park_key, DAY(ordered_pt) AS day_pt, HOUR(ordered_pt) AS hour_pt, COUNT(*) AS reservations
  FROM orders_pt
  GROUP BY park_key, DAY(ordered_pt), HOUR(ordered_pt)
),
cell_rank AS (
  SELECT park_key, day_pt, hour_pt, reservations,
         ROW_NUMBER() OVER (PARTITION BY park_key ORDER BY reservations DESC, day_pt, hour_pt) AS rn,
         SUM(reservations) OVER (PARTITION BY park_key)                                          AS park_total
  FROM cells
),
hour_rank AS (          -- park x Pacific hour, any day
  SELECT park_key, hour_pt, reservations,
         ROW_NUMBER() OVER (PARTITION BY park_key ORDER BY reservations DESC, hour_pt) AS rn
  FROM (SELECT park_key, hour_pt, SUM(reservations) AS reservations FROM cells GROUP BY park_key, hour_pt) AS h
),
top_cells AS (
  SELECT park_key, park_total,
         MAX(CASE WHEN rn = 1 THEN day_pt END)       AS cell_day,
         MAX(CASE WHEN rn = 1 THEN hour_pt END)      AS cell_hour,
         MAX(CASE WHEN rn = 1 THEN reservations END) AS cell_reservations,
         MAX(CASE WHEN rn = 2 THEN reservations END) AS second_cell_reservations
  FROM cell_rank
  WHERE rn <= 2
  GROUP BY park_key, park_total
),
top_hours AS (
  SELECT park_key, hour_pt AS top_hour, reservations AS top_hour_reservations
  FROM hour_rank
  WHERE rn = 1
),
leads AS (              -- second pass over the reservations, with each park's busiest hour and cell known
  SELECT o.park_key,
         COUNT_IF(DAY(o.ordered_pt) = c.cell_day AND HOUR(o.ordered_pt) = c.cell_hour
                  AND MINUTE(o.ordered_pt) < 15)                                          AS cell_first_15min,
         percentile(CASE WHEN HOUR(o.ordered_pt) = h.top_hour  THEN o.lead_days END, 0.5) AS median_lead_top_hour,
         percentile(CASE WHEN HOUR(o.ordered_pt) <> h.top_hour THEN o.lead_days END, 0.5) AS median_lead_other_hours
  FROM orders_pt AS o
  JOIN top_cells AS c
    ON c.park_key = o.park_key
  JOIN top_hours AS h
    ON h.park_key = o.park_key
  GROUP BY o.park_key
)
SELECT p.park_code,
       c.park_total                                                  AS timed_camping_reservations,
       h.top_hour                                                    AS busiest_hour_pt,
       ROUND(100 * h.top_hour_reservations / c.park_total, 2)        AS busiest_hour_pct,
       c.cell_day                                                    AS busiest_cell_day_of_month,
       c.cell_hour                                                   AS busiest_cell_hour_pt,
       ROUND(100 * c.cell_reservations / c.park_total, 2)            AS busiest_cell_pct,
       ROUND(100 * l.cell_first_15min / c.park_total, 2)             AS busiest_cell_first_15min_pct,
       ROUND(100 * c.second_cell_reservations / c.park_total, 2)     AS second_cell_pct,
       l.median_lead_top_hour                                        AS median_lead_days_busiest_hour,
       l.median_lead_other_hours                                     AS median_lead_days_other_hours
FROM top_cells AS c
JOIN top_hours AS h
  ON h.park_key = c.park_key
JOIN leads AS l
  ON l.park_key = c.park_key
JOIN workspace.nps_tourism.dim_park AS p
  ON p.park_key = c.park_key
ORDER BY p.park_code
