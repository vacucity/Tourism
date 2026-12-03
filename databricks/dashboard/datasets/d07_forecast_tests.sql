-- Dashboard dataset forecast_tests: the held-out results of the two run-once forecast tests (10 rows)
-- One row per park and signal, from the primary rows of a2_forecast_summary (06_forecast_test, test A2: camping
-- reservations on the books at day 1) and news_forecast_summary (08_news_test: news coverage of the month before).
-- MAPE over the 21 held-out months, 2024-01 to 2025-09, rounded to 2 decimals as the pass rules compare it;
-- mape_reduction is B minus R of the rounded values. res_lowered and news_lowered are 1 where R is lower.
WITH t AS (
  SELECT 'bookings' AS signal, park_code, n_months, error_b, error_r, r_lower, months_r_lower
  FROM workspace.nps_tourism.a2_forecast_summary
  WHERE `check` = 'primary'
  UNION ALL
  SELECT 'news' AS signal, park_code, n_months, error_b, error_r, r_lower, months_r_lower
  FROM workspace.nps_tourism.news_forecast_summary
  WHERE `check` = 'primary'
)
SELECT park_code, signal, concat(park_code, ' ', signal) AS bar_label, n_months AS held_out_months,
       ROUND(error_b, 2) AS mape_b, ROUND(error_r, 2) AS mape_r,
       ROUND(ROUND(error_b, 2) - ROUND(error_r, 2), 2) AS mape_reduction,
       CASE WHEN signal = 'bookings' AND r_lower THEN 1 ELSE 0 END AS res_lowered,
       CASE WHEN signal = 'news' AND r_lower THEN 1 ELSE 0 END AS news_lowered,
       months_r_lower
FROM t
ORDER BY signal, park_code
