-- Dashboard dataset star_tables: the row count of each of the 13 star tables (6 of 09_star_schema, 7 of
-- 10_detail_star)
SELECT 1 AS sort_order, 'monthly' AS star, 'dim_park' AS table_name, 'park' AS grain, COUNT(*) AS row_count FROM workspace.nps_tourism.dim_park
UNION ALL SELECT 2, 'monthly', 'dim_month', 'month', COUNT(*) FROM workspace.nps_tourism.dim_month
UNION ALL SELECT 3, 'monthly', 'fact_park_month', 'park x month', COUNT(*) FROM workspace.nps_tourism.fact_park_month
UNION ALL SELECT 4, 'monthly', 'fact_park_month_reservations', 'park x month', COUNT(*) FROM workspace.nps_tourism.fact_park_month_reservations
UNION ALL SELECT 5, 'monthly', 'fact_month_gkg', 'month, no park', COUNT(*) FROM workspace.nps_tourism.fact_month_gkg
UNION ALL SELECT 6, 'monthly', 'fact_park_month_news', 'park x month', COUNT(*) FROM workspace.nps_tourism.fact_park_month_news
UNION ALL SELECT 7, 'detail', 'dim_date', 'day', COUNT(*) FROM workspace.nps_tourism.dim_date
UNION ALL SELECT 8, 'detail', 'dim_time_of_day', '15-minute UTC slot', COUNT(*) FROM workspace.nps_tourism.dim_time_of_day
UNION ALL SELECT 9, 'detail', 'dim_facility', 'facility', COUNT(*) FROM workspace.nps_tourism.dim_facility
UNION ALL SELECT 10, 'detail', 'fact_reservation', 'reservation (row level, count only)', COUNT(*) FROM workspace.nps_tourism.fact_reservation
UNION ALL SELECT 11, 'detail', 'fact_news_match', 'record x URL x park', COUNT(*) FROM workspace.nps_tourism.fact_news_match
UNION ALL SELECT 12, 'detail', 'fact_gkg_file', '15-minute GKG file', COUNT(*) FROM workspace.nps_tourism.fact_gkg_file
UNION ALL SELECT 13, 'detail', 'fact_park_day', 'park x day', COUNT(*) FROM workspace.nps_tourism.fact_park_day
ORDER BY sort_order
