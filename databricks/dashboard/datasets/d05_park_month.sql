-- Dashboard dataset park_month: NPS recreation visits per park and calendar month (660 rows)
SELECT p.park_code, v.month_key, m.month_start, v.visitors
FROM workspace.nps_tourism.fact_park_month AS v
JOIN workspace.nps_tourism.dim_park AS p ON p.park_key = v.park_key
JOIN workspace.nps_tourism.dim_month AS m ON m.month_key = v.month_key
ORDER BY p.park_code, v.month_key
