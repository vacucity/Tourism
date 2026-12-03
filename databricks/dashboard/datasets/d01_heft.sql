-- Dashboard dataset heft: whole-warehouse totals in one row
-- Reservations and news matches are counted (COUNT), never listed. fact_gkg_file is summed alone, the bytes in
-- TB (1e12 bytes).
WITH res AS (SELECT COUNT(*) AS reservations FROM workspace.nps_tourism.fact_reservation),
news AS (SELECT COUNT(*) AS news_matches FROM workspace.nps_tourism.fact_news_match),
gkg AS (
  SELECT COUNT(*) AS gkg_files, SUM(is_ok) AS gkg_files_ok, SUM(records) AS gkg_records,
         ROUND(SUM(downloaded_bytes) / 1e12, 2) AS tb_downloaded,
         ROUND(SUM(decompressed_bytes) / 1e12, 2) AS tb_decompressed
  FROM workspace.nps_tourism.fact_gkg_file
),
days AS (SELECT COUNT(*) AS park_days FROM workspace.nps_tourism.fact_park_day),
visits AS (SELECT SUM(visitors) AS visits FROM workspace.nps_tourism.fact_park_month)
SELECT res.reservations, news.news_matches, gkg.gkg_files, gkg.gkg_files_ok, gkg.gkg_records,
       gkg.tb_downloaded, gkg.tb_decompressed, days.park_days, visits.visits
FROM res CROSS JOIN news CROSS JOIN gkg CROSS JOIN days CROSS JOIN visits
