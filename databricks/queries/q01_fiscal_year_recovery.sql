-- Q01 Fiscal-year recovery
-- Question:  Through the 2020 closures and after, did camping and news move with visits, year by year?
-- Tables:    fact_park_month, fact_park_month_reservations, fact_park_month_news, fact_park_day, fact_reservation,
--            fact_month_gkg, dim_month, dim_date (fiscal year of the night and of the stay start), dim_park
-- Technique: drill-across of six facts, each summed to park x fiscal year before the join; COUNT(DISTINCT) per
--            year (non-additive); news per million recomputed from the sums; LAG and MAX(CASE ...) over two named
--            windows; NULLIF on every division (ANSI mode)
-- Read it:   one row per park x fiscal year FY2016..FY2025. *_index = 100 x the year / FY2019, the last year
--            before the closures (NULL when the FY2019 value is 0). Compare visitors_index with stays_index and
--            site_nights_index, next to campgrounds: camping can grow faster than visits.
--
-- Notes:
-- One row per park x fiscal year FY2016..FY2025 (October to September: the RIDB files are fiscal years, and stays
-- are published through 2025-09, so every year here is whole). Indexes are 100 x the year / FY2019, the last year
-- before the closures. visitors_yoy_pct is recomputed from the yearly sums with LAG, never averaged.
-- Drill-across: each fact is summed to park x fiscal year on its own, then the results are joined.
--   fact_park_month (+ the two 1:1 monthly facts) visits, closed months, complete months, camping stays, news matches
--   fact_park_day                                 camping site-nights, by the fiscal year of the night
--   fact_reservation                              campgrounds = distinct facilities with a camping stay (a distinct
--                                                 count: not additive over years, so counted per year)
--   fact_month_gkg                                GKG records, summed per fiscal year once (it has no park)
-- news_url_per_million = 1e6 x SUM(news_url) / SUM(records), never a sum or mean of the monthly shares.
-- YELL's campgrounds enter the files in 2021, so its FY2019 camping base is 0 and its camping indexes are NULL.
WITH month_fy AS (
  SELECT month_key, CASE WHEN month >= 10 THEN year + 1 ELSE year END AS fiscal_year
  FROM workspace.nps_tourism.dim_month
),
park_fy AS (            -- the three park x month facts join 1:1 on (park_key, month_key), then sum to the year
  SELECT v.park_key, f.fiscal_year,
         SUM(v.visitors)           AS visitors,
         COUNT_IF(v.visitors = 0)  AS closed_months,
         SUM(r.otb_complete)       AS complete_months,
         SUM(r.camping_stays)      AS camping_stays,
         SUM(n.news_url)           AS news_url
  FROM workspace.nps_tourism.fact_park_month AS v
  JOIN month_fy AS f
    ON f.month_key = v.month_key
  JOIN workspace.nps_tourism.fact_park_month_reservations AS r
    ON r.park_key = v.park_key AND r.month_key = v.month_key
  JOIN workspace.nps_tourism.fact_park_month_news AS n
    ON n.park_key = v.park_key AND n.month_key = v.month_key
  GROUP BY v.park_key, f.fiscal_year
),
nights_fy AS (
  SELECT f.park_key, d.fiscal_year, SUM(f.camping_site_nights) AS site_nights
  FROM workspace.nps_tourism.fact_park_day AS f
  JOIN workspace.nps_tourism.dim_date AS d
    ON d.date_key = f.date_key
  GROUP BY f.park_key, d.fiscal_year
),
campgrounds_fy AS (
  SELECT f.park_key, d.fiscal_year, COUNT(DISTINCT f.facility_key) AS campgrounds
  FROM workspace.nps_tourism.fact_reservation AS f
  JOIN workspace.nps_tourism.dim_date AS d
    ON d.date_key = f.start_date_key
  WHERE f.family = 'camping'
  GROUP BY f.park_key, d.fiscal_year
),
gkg_fy AS (
  SELECT f.fiscal_year, SUM(g.records) AS records
  FROM workspace.nps_tourism.fact_month_gkg AS g
  JOIN month_fy AS f
    ON f.month_key = g.month_key
  GROUP BY f.fiscal_year
),
fy AS (
  SELECT p.park_code, a.fiscal_year, a.visitors, a.closed_months, a.complete_months, a.camping_stays,
         COALESCE(c.campgrounds, 0)              AS campgrounds,
         s.site_nights,
         1e6 * a.news_url / NULLIF(g.records, 0) AS news_url_per_million
  FROM park_fy AS a
  JOIN nights_fy AS s
    ON s.park_key = a.park_key AND s.fiscal_year = a.fiscal_year
  LEFT JOIN campgrounds_fy AS c
    ON c.park_key = a.park_key AND c.fiscal_year = a.fiscal_year
  JOIN gkg_fy AS g
    ON g.fiscal_year = a.fiscal_year
  JOIN workspace.nps_tourism.dim_park AS p
    ON p.park_key = a.park_key
  WHERE a.fiscal_year BETWEEN 2016 AND 2025
)
SELECT park_code,
       fiscal_year,
       visitors,
       ROUND(100 * (visitors - LAG(visitors) OVER w) / NULLIF(LAG(visitors) OVER w, 0), 1)                  AS visitors_yoy_pct,
       ROUND(100 * visitors / NULLIF(MAX(CASE WHEN fiscal_year = 2019 THEN visitors END) OVER per_park, 0), 1) AS visitors_index,
       camping_stays,
       ROUND(100 * camping_stays / NULLIF(MAX(CASE WHEN fiscal_year = 2019 THEN camping_stays END) OVER per_park, 0), 1) AS stays_index,
       site_nights,
       ROUND(100 * site_nights / NULLIF(MAX(CASE WHEN fiscal_year = 2019 THEN site_nights END) OVER per_park, 0), 1)     AS site_nights_index,
       campgrounds,
       ROUND(news_url_per_million, 1)                                                                       AS news_url_per_million,
       ROUND(100 * news_url_per_million / NULLIF(MAX(CASE WHEN fiscal_year = 2019 THEN news_url_per_million END) OVER per_park, 0), 1) AS news_index,
       closed_months,
       complete_months
FROM fy
WINDOW w        AS (PARTITION BY park_code ORDER BY fiscal_year),
       per_park AS (PARTITION BY park_code)
ORDER BY park_code, fiscal_year
