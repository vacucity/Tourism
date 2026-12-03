-- Dashboard dataset grain_ladder: one total at the transaction (or 15-minute file), day and month grain
-- Each CTE that enters the CROSS JOINs is one row (gkg_day, one row per UTC day, is summed in records_day).
-- dim_date has no declared key to dim_month, so the LEFT JOIN marks the days of the 132 months
-- 2015-01..2025-12. The last three columns are equal in every row.
WITH stays_detail AS (
  SELECT COUNT(*) AS all_dates, COUNT_IF(m.month_key IS NOT NULL) AS in_months
  FROM workspace.nps_tourism.fact_reservation AS f
  JOIN workspace.nps_tourism.dim_date AS d ON d.date_key = f.start_date_key
  LEFT JOIN workspace.nps_tourism.dim_month AS m ON m.month_key = d.month_key
),
news_detail AS (
  SELECT COUNT(*) AS all_dates, COUNT_IF(m.month_key IS NOT NULL) AS in_months
  FROM workspace.nps_tourism.fact_news_match AS f
  JOIN workspace.nps_tourism.dim_date AS d ON d.date_key = f.file_date_key
  LEFT JOIN workspace.nps_tourism.dim_month AS m ON m.month_key = d.month_key
),
records_detail AS (
  SELECT SUM(f.records) AS all_dates, SUM(CASE WHEN m.month_key IS NOT NULL THEN f.records END) AS in_months
  FROM workspace.nps_tourism.fact_gkg_file AS f
  JOIN workspace.nps_tourism.dim_date AS d ON d.date_key = f.file_date_key
  LEFT JOIN workspace.nps_tourism.dim_month AS m ON m.month_key = d.month_key
),
gkg_day AS (
  SELECT file_date_key, SUM(records) AS records FROM workspace.nps_tourism.fact_gkg_file GROUP BY file_date_key
),
records_day AS (
  SELECT SUM(g.records) AS records
  FROM gkg_day AS g
  JOIN workspace.nps_tourism.dim_date AS d ON d.date_key = g.file_date_key
  JOIN workspace.nps_tourism.dim_month AS m ON m.month_key = d.month_key
),
park_day AS (SELECT SUM(all_stays) AS stays, SUM(news_all) AS news FROM workspace.nps_tourism.fact_park_day),
stays_month AS (SELECT SUM(all_stays) AS stays FROM workspace.nps_tourism.fact_park_month_reservations),
news_month AS (SELECT SUM(news_all) AS news FROM workspace.nps_tourism.fact_park_month_news),
records_month AS (SELECT SUM(records) AS records FROM workspace.nps_tourism.fact_month_gkg)
SELECT 1 AS sort_order, 'Reservations (stays, all programs)' AS measure,
       s.all_dates AS transaction_all_dates, s.in_months AS transaction_2015_2025,
       pd.stays AS day_level_2015_2025, sm.stays AS month_level_2015_2025
FROM stays_detail AS s CROSS JOIN park_day AS pd CROSS JOIN stays_month AS sm
UNION ALL
SELECT 2, 'News matches (record x URL x park)', n.all_dates, n.in_months, pd.news, nm.news
FROM news_detail AS n CROSS JOIN park_day AS pd CROSS JOIN news_month AS nm
UNION ALL
SELECT 3, 'GDELT GKG records (day level = files summed by UTC day)', r.all_dates, r.in_months, rd.records, rm.records
FROM records_detail AS r CROSS JOIN records_day AS rd CROSS JOIN records_month AS rm
ORDER BY sort_order
