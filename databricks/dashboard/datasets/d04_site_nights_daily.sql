-- Dashboard dataset site_nights_daily: camping site-nights per park and night, FY2021-FY2025
-- One row per park-day (all five parks have camping in these fiscal years). Site-nights are never added to stays.
SELECT p.park_code, d.date_key, d.calendar_date, f.camping_site_nights
FROM workspace.nps_tourism.fact_park_day AS f
JOIN workspace.nps_tourism.dim_date AS d ON d.date_key = f.date_key
JOIN workspace.nps_tourism.dim_park AS p ON p.park_key = f.park_key
WHERE d.fiscal_year BETWEEN 2021 AND 2025
ORDER BY p.park_code, d.date_key
