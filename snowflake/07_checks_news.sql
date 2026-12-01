-- 07 Checks for the news facts: read-only. Compares DW.FACT_MONTH_GKG and DW.FACT_PARK_MONTH_NEWS with staging
-- (the CSVs), with DIM_MONTH and FACT_PARK_MONTH, and with the values of the CSVs exported by 07_gdelt_news.
-- Run 06_load_news.sql first. Run each statement with Run to see its result.

USE ROLE SYSADMIN;
USE WAREHOUSE CLASS_WH;
USE DATABASE NPS_TOURISM;

-- 1. Rows, keys, orphans, NULLs and the rules of the measures: every row says PASS.
-- Snowflake does not enforce PRIMARY KEY and FOREIGN KEY, so these queries are the actual test.
-- Expected values from the CSVs exported by 07_gdelt_news: gold_month_gkg.csv has 132 rows and no NULL;
-- gold_park_month_news.csv has 660 rows and 20 NULL cells, the four news columns of the 5 rows of 2015-01, the only
-- month with no ok GKG file (records = 0).
-- Checks 23 and 24 recompute the shares as 07_gdelt_news does, 1e6 x count / records in 64-bit floats, and allow a
-- relative difference of 1e-9.
WITH results AS (
  SELECT 1 AS n, 'fact_month_gkg rows' AS check_name, 132 AS expected,
         (SELECT COUNT(*) FROM DW.FACT_MONTH_GKG) AS actual
  UNION ALL
  SELECT 2, 'fact_park_month_news rows', 660,
         (SELECT COUNT(*) FROM DW.FACT_PARK_MONTH_NEWS)
  UNION ALL
  SELECT 3, 'fact_month_gkg rows minus staging rows', 0,
         (SELECT COUNT(*) FROM DW.FACT_MONTH_GKG) - (SELECT COUNT(*) FROM STAGING.GOLD_MONTH_GKG)
  UNION ALL
  SELECT 4, 'fact_park_month_news rows minus staging rows', 0,
         (SELECT COUNT(*) FROM DW.FACT_PARK_MONTH_NEWS) - (SELECT COUNT(*) FROM STAGING.GOLD_PARK_MONTH_NEWS)
  UNION ALL
  SELECT 5, 'duplicate month_key in fact_month_gkg', 0,
         (SELECT COUNT(*) - COUNT(DISTINCT month_key) FROM DW.FACT_MONTH_GKG)
  UNION ALL
  SELECT 6, 'duplicate park x month in fact_park_month_news', 0,
         (SELECT COUNT(*) - COUNT(DISTINCT park_key, month_key) FROM DW.FACT_PARK_MONTH_NEWS)
  UNION ALL
  SELECT 7, 'news rows whose park_key is not in dim_park', 0,
         (SELECT COUNT(*) FROM DW.FACT_PARK_MONTH_NEWS f
          LEFT JOIN DW.DIM_PARK p ON p.park_key = f.park_key
          WHERE p.park_key IS NULL)
  UNION ALL
  SELECT 8, 'news rows whose month_key is not in dim_month', 0,
         (SELECT COUNT(*) FROM DW.FACT_PARK_MONTH_NEWS f
          LEFT JOIN DW.DIM_MONTH m ON m.month_key = f.month_key
          WHERE m.month_key IS NULL)
  UNION ALL
  -- One row per month of DIM_MONTH: every month_key is in both tables, so FACT_MONTH_GKG has the 132 months
  SELECT 9, 'months in fact_month_gkg or dim_month only', 0,
         (SELECT COUNT(*) FROM DW.FACT_MONTH_GKG k
          FULL OUTER JOIN DW.DIM_MONTH m ON m.month_key = k.month_key
          WHERE k.month_key IS NULL OR m.month_key IS NULL)
  UNION ALL
  -- Same grain as FACT_PARK_MONTH: every key is in both facts, so the two join 1:1
  SELECT 10, 'keys in one fact only (visits or news)', 0,
         (SELECT COUNT(*) FROM DW.FACT_PARK_MONTH v
          FULL OUTER JOIN DW.FACT_PARK_MONTH_NEWS n
            ON n.park_key = v.park_key AND n.month_key = v.month_key
          WHERE v.park_key IS NULL OR n.park_key IS NULL)
  UNION ALL
  -- Every news row has its denominator
  SELECT 11, 'news rows whose month is not in fact_month_gkg', 0,
         (SELECT COUNT(*) FROM DW.FACT_PARK_MONTH_NEWS n
          LEFT JOIN DW.FACT_MONTH_GKG k ON k.month_key = n.month_key
          WHERE k.month_key IS NULL)
  UNION ALL
  SELECT 12, 'NULL cells in fact_month_gkg', 0,
         (SELECT (COUNT(*) - COUNT(month_key)) + (COUNT(*) - COUNT(files_listed)) + (COUNT(*) - COUNT(files_ok))
                 + (COUNT(*) - COUNT(slots)) + (COUNT(*) - COUNT(coverage)) + (COUNT(*) - COUNT(records))
          FROM DW.FACT_MONTH_GKG)
  UNION ALL
  SELECT 13, 'NULL cells in fact_park_month_news', 20,
         (SELECT (COUNT(*) - COUNT(park_key)) + (COUNT(*) - COUNT(month_key))
                 + (COUNT(*) - COUNT(news_all)) + (COUNT(*) - COUNT(news_url))
                 + (COUNT(*) - COUNT(news_all_per_million)) + (COUNT(*) - COUNT(news_url_per_million))
          FROM DW.FACT_PARK_MONTH_NEWS)
  UNION ALL
  -- With check 13: the 20 NULL cells are the four news columns of the 5 rows of 2015-01, all four NULL together
  SELECT 14, 'news rows with a NULL outside 2015-01, or with only some news columns NULL', 0,
         (SELECT COUNT_IF((news_all IS NULL AND month_key <> 201501)
                          OR (news_all IS NULL) <> (news_url IS NULL)
                          OR (news_all IS NULL) <> (news_all_per_million IS NULL)
                          OR (news_all IS NULL) <> (news_url_per_million IS NULL))
          FROM DW.FACT_PARK_MONTH_NEWS)
  UNION ALL
  -- NULL means "no ok GKG file in the month": the news columns are NULL exactly where records = 0
  SELECT 15, 'news rows NULL where records > 0, or not NULL where records = 0', 0,
         (SELECT COUNT_IF((n.news_all IS NULL) <> (k.records = 0))
          FROM DW.FACT_PARK_MONTH_NEWS n
          JOIN DW.FACT_MONTH_GKG k ON k.month_key = n.month_key)
  UNION ALL
  SELECT 16, 'months with records = 0 (2015-01 only)', 1,
         (SELECT COUNT_IF(records = 0) FROM DW.FACT_MONTH_GKG)
  UNION ALL
  SELECT 17, 'months with files_ok = 0 but records > 0, or the reverse', 0,
         (SELECT COUNT_IF((files_ok = 0) <> (records = 0)) FROM DW.FACT_MONTH_GKG)
  UNION ALL
  -- The URL-rule matches are a part of all matches
  SELECT 18, 'news rows breaking 0 <= news_url <= news_all', 0,
         (SELECT COUNT_IF(news_url > news_all OR news_url < 0) FROM DW.FACT_PARK_MONTH_NEWS)
  UNION ALL
  -- Files scanned ok are a part of the files listed, which are a part of the 15-minute slots
  SELECT 19, 'months breaking 0 <= files_ok <= files_listed <= slots', 0,
         (SELECT COUNT_IF(files_ok > files_listed OR files_listed > slots OR files_ok < 0 OR records < 0)
          FROM DW.FACT_MONTH_GKG)
  UNION ALL
  SELECT 20, 'months with slots not 96 x days_in_month', 0,
         (SELECT COUNT_IF(k.slots <> 96 * m.days_in_month)
          FROM DW.FACT_MONTH_GKG k
          JOIN DW.DIM_MONTH m ON m.month_key = k.month_key)
  UNION ALL
  SELECT 21, 'months with coverage outside [0, 1]', 0,
         (SELECT COUNT_IF(coverage < 0 OR coverage > 1) FROM DW.FACT_MONTH_GKG)
  UNION ALL
  SELECT 22, 'months with coverage not files_ok / slots (within 1e-12)', 0,
         (SELECT COUNT_IF(ABS(coverage - CAST(files_ok AS DOUBLE) / slots) > 1e-12) FROM DW.FACT_MONTH_GKG)
  UNION ALL
  -- NULLIF: no division by 0 in 2015-01, where the per-million columns are NULL (checks 14 and 15)
  SELECT 23, 'news rows with news_all_per_million not 1e6 x news_all / records (1e-9 relative)', 0,
         (SELECT COUNT_IF(ABS(n.news_all_per_million - 1e6 * CAST(n.news_all AS DOUBLE) / NULLIF(k.records, 0))
                          > 1e-9 * ABS(1e6 * CAST(n.news_all AS DOUBLE) / NULLIF(k.records, 0)))
          FROM DW.FACT_PARK_MONTH_NEWS n
          JOIN DW.FACT_MONTH_GKG k ON k.month_key = n.month_key)
  UNION ALL
  SELECT 24, 'news rows with news_url_per_million not 1e6 x news_url / records (1e-9 relative)', 0,
         (SELECT COUNT_IF(ABS(n.news_url_per_million - 1e6 * CAST(n.news_url AS DOUBLE) / NULLIF(k.records, 0))
                          > 1e-9 * ABS(1e6 * CAST(n.news_url AS DOUBLE) / NULLIF(k.records, 0)))
          FROM DW.FACT_PARK_MONTH_NEWS n
          JOIN DW.FACT_MONTH_GKG k ON k.month_key = n.month_key)
)
SELECT n, check_name, expected, actual, IFF(actual = expected, 'PASS', 'FAIL') AS result
FROM results
ORDER BY n;

-- 2a. FACT_MONTH_GKG holds exactly gold_month_gkg.csv: join it back to the CSV layout (month_start from DIM_MONTH)
-- and compare every column with staging. IS DISTINCT FROM treats two NULLs as equal. Expect rows_differing = 0.
WITH star AS (
  SELECT k.month_key, m.month_start, k.files_listed, k.files_ok, k.slots, k.coverage, k.records
  FROM DW.FACT_MONTH_GKG k
  JOIN DW.DIM_MONTH m ON m.month_key = k.month_key
)
SELECT COUNT(*) AS rows_differing
FROM STAGING.GOLD_MONTH_GKG g
FULL OUTER JOIN star s
  ON s.month_key = g.month_key
WHERE g.month_key IS NULL OR s.month_key IS NULL
   OR g.month_start  IS DISTINCT FROM s.month_start
   OR g.files_listed IS DISTINCT FROM s.files_listed
   OR g.files_ok     IS DISTINCT FROM s.files_ok
   OR g.slots        IS DISTINCT FROM s.slots
   OR g.coverage     IS DISTINCT FROM s.coverage
   OR g.records      IS DISTINCT FROM s.records;

-- 2b. FACT_PARK_MONTH_NEWS holds exactly gold_park_month_news.csv, compared the same way. Expect rows_differing = 0.
WITH star AS (
  SELECT p.park_code, f.month_key, m.month_start, f.news_all, f.news_url, f.news_all_per_million,
         f.news_url_per_million
  FROM DW.FACT_PARK_MONTH_NEWS f
  JOIN DW.DIM_PARK p  ON p.park_key = f.park_key
  JOIN DW.DIM_MONTH m ON m.month_key = f.month_key
)
SELECT COUNT(*) AS rows_differing
FROM STAGING.GOLD_PARK_MONTH_NEWS g
FULL OUTER JOIN star s
  ON s.park_code = g.park_code AND s.month_key = g.month_key
WHERE g.park_code IS NULL OR s.park_code IS NULL
   OR g.month_start          IS DISTINCT FROM s.month_start
   OR g.news_all             IS DISTINCT FROM s.news_all
   OR g.news_url             IS DISTINCT FROM s.news_url
   OR g.news_all_per_million IS DISTINCT FROM s.news_all_per_million
   OR g.news_url_per_million IS DISTINCT FROM s.news_url_per_million;

-- 3a. Totals of FACT_MONTH_GKG: the three rows must be identical.
-- Row 1 holds the sums of gold_month_gkg.csv as exported by 07_gdelt_news (132 months, 2015-01..2025-12).
SELECT 1 AS n, 'gold_month_gkg.csv' AS source, 132 AS months, 373743 AS files_listed, 373615 AS files_ok,
       385728 AS slots, 703098249 AS records, 1 AS months_without_records
UNION ALL
SELECT 2, 'STAGING.GOLD_MONTH_GKG', COUNT(*), SUM(files_listed), SUM(files_ok), SUM(slots), SUM(records),
       COUNT_IF(records = 0)
FROM STAGING.GOLD_MONTH_GKG
UNION ALL
SELECT 3, 'DW.FACT_MONTH_GKG', COUNT(*), SUM(files_listed), SUM(files_ok), SUM(slots), SUM(records),
       COUNT_IF(records = 0)
FROM DW.FACT_MONTH_GKG
ORDER BY n;

-- 3b. Totals of FACT_PARK_MONTH_NEWS: the three rows must be identical.
-- Row 1 holds the sums of gold_park_month_news.csv as exported by 07_gdelt_news. The per-million columns are not
-- summed: they are semi-additive (parks, not months).
SELECT 1 AS n, 'gold_park_month_news.csv' AS source, 660 AS park_months, 612919 AS news_all, 174604 AS news_url,
       5 AS rows_with_null_news
UNION ALL
SELECT 2, 'STAGING.GOLD_PARK_MONTH_NEWS', COUNT(*), SUM(news_all), SUM(news_url), COUNT_IF(news_all IS NULL)
FROM STAGING.GOLD_PARK_MONTH_NEWS
UNION ALL
SELECT 3, 'DW.FACT_PARK_MONTH_NEWS', COUNT(*), SUM(news_all), SUM(news_url), COUNT_IF(news_all IS NULL)
FROM DW.FACT_PARK_MONTH_NEWS
ORDER BY n;

-- 3c. News per park, CSV vs staging vs the fact: 5 rows, all MATCH.
-- The csv values are the per-park sums of gold_park_month_news.csv, 2015-01..2025-12.
WITH csv AS (
  SELECT * FROM (VALUES
    ('GRCA',  56664, 23085),
    ('GRSM',  58840,  9647),
    ('YELL', 270675, 90045),
    ('YOSE', 179127, 43088),
    ('ZION',  47613,  8739)
  ) AS c (park_code, news_all, news_url)
),
staging AS (
  SELECT park_code, SUM(news_all) AS news_all, SUM(news_url) AS news_url
  FROM STAGING.GOLD_PARK_MONTH_NEWS
  GROUP BY park_code
),
star AS (
  SELECT p.park_code, SUM(f.news_all) AS news_all, SUM(f.news_url) AS news_url
  FROM DW.FACT_PARK_MONTH_NEWS f
  JOIN DW.DIM_PARK p ON p.park_key = f.park_key
  GROUP BY p.park_code
)
SELECT
  COALESCE(c.park_code, g.park_code, s.park_code) AS park_code,
  c.news_all AS csv_news_all, g.news_all AS staging_news_all, s.news_all AS star_news_all,
  c.news_url AS csv_news_url, g.news_url AS staging_news_url, s.news_url AS star_news_url,
  IFF(c.news_all = g.news_all AND g.news_all = s.news_all
      AND c.news_url = g.news_url AND g.news_url = s.news_url, 'MATCH', 'DIFF') AS result
FROM csv c
FULL OUTER JOIN staging g ON g.park_code = c.park_code
FULL OUTER JOIN star s    ON s.park_code = COALESCE(c.park_code, g.park_code)
ORDER BY 1;

-- 4. Declared constraints: 5 rows (1 primary key and 1 foreign key on FACT_MONTH_GKG, 1 primary key and 2 foreign
-- keys on FACT_PARK_MONTH_NEWS), none enforced
SELECT table_name, constraint_name, constraint_type, enforced
FROM NPS_TOURISM.INFORMATION_SCHEMA.TABLE_CONSTRAINTS
WHERE table_schema = 'DW' AND table_name IN ('FACT_MONTH_GKG', 'FACT_PARK_MONTH_NEWS')
ORDER BY table_name, constraint_type, constraint_name;

-- 5. Business query 1: visits and news coverage per park in 2024, across three facts.
-- Each fact is summed on its own, then the results are joined (a drill-across through the shared dimensions):
-- visits per park x year from FACT_PARK_MONTH, URL-rule matches per park x year from FACT_PARK_MONTH_NEWS, and the
-- GKG records of the year from FACT_MONTH_GKG, summed over the 12 months once, not once per park.
-- news_url_per_million_2024 = 1e6 x the year's matches / the year's records. The mean of the 12 monthly
-- news_url_per_million values is a different number (YELL 137.48), because the months have different records.
-- Expected, from the committed CSVs (visitors from docs/week8/a2_inputs/a2_inputs_park_month.csv, equal to
-- gold_park_month; news from gold_park_month_news.csv and gold_month_gkg.csv), records_2024 = 50,210,248 in every row:
--   GRSM visitors 12,191,834, news_url 353, per million 7.03
--   ZION visitors 4,946,592, news_url 385, per million 7.67
--   GRCA visitors 4,919,163, news_url 2,396, per million 47.72
--   YELL visitors 4,744,353, news_url 6,924, per million 137.90
--   YOSE visitors 4,121,807, news_url 830, per million 16.53
WITH visits AS (
  SELECT f.park_key, SUM(f.visitors) AS visitors_2024
  FROM DW.FACT_PARK_MONTH f
  JOIN DW.DIM_MONTH m ON m.month_key = f.month_key
  WHERE m.year = 2024
  GROUP BY f.park_key
),
news AS (
  SELECT n.park_key, SUM(n.news_url) AS news_url_2024
  FROM DW.FACT_PARK_MONTH_NEWS n
  JOIN DW.DIM_MONTH m ON m.month_key = n.month_key
  WHERE m.year = 2024
  GROUP BY n.park_key
),
gkg AS (
  SELECT SUM(k.records) AS records_2024
  FROM DW.FACT_MONTH_GKG k
  JOIN DW.DIM_MONTH m ON m.month_key = k.month_key
  WHERE m.year = 2024
)
SELECT
  p.park_code,
  p.park_name,
  v.visitors_2024,
  n.news_url_2024,
  g.records_2024,
  -- DOUBLE division as in 03_checks.sql; NULLIF gives NULL instead of dividing by zero
  ROUND(1e6 * CAST(n.news_url_2024 AS DOUBLE) / NULLIF(g.records_2024, 0), 2) AS news_url_per_million_2024
FROM DW.DIM_PARK p
JOIN visits v ON v.park_key = p.park_key
JOIN news n   ON n.park_key = p.park_key
CROSS JOIN gkg g
ORDER BY v.visitors_2024 DESC;

-- 6. Business query 2: GDELT coverage per year, and the months under 95% of the 15-minute files.
-- The coverage of a year is SUM(files_ok) / SUM(slots), not the mean of the monthly coverage.
-- Expected, from gold_month_gkg.csv: 12 months under 0.95 in 7 years. 2025: coverage_pct 95.20, months Jun (the
-- outage of 2025-06-15..2025-07-01, 1,311 of 2,880 files). 2015: Jan (no file before 2015-02-18), Feb, Oct.
-- 2017: Dec. 2018: Jan, Feb, Apr. 2020: Oct, Nov. 2021: Aug. 2023: Mar. 2016, 2019, 2022 and 2024: none (empty list).
-- coverage_pct 2015-2025: 85.92, 99.87, 97.17, 97.17, 99.97, 92.64, 98.26, 99.75, 99.51, 99.99, 95.20.
SELECT
  m.year,
  COUNT(*)                                                       AS months,
  SUM(k.files_listed)                                            AS files_listed,
  SUM(k.files_ok)                                                AS files_ok,
  SUM(k.slots)                                                   AS slots,
  ROUND(100 * CAST(SUM(k.files_ok) AS DOUBLE) / SUM(k.slots), 2) AS coverage_pct,
  SUM(k.records)                                                 AS records,
  COUNT_IF(k.coverage < 0.95)                                    AS months_under_95,
  LISTAGG(IFF(k.coverage < 0.95, m.month_name, NULL), ', ') WITHIN GROUP (ORDER BY m.month_key) AS months_under_95_list
FROM DW.FACT_MONTH_GKG k
JOIN DW.DIM_MONTH m ON m.month_key = k.month_key
GROUP BY m.year
ORDER BY m.year;
