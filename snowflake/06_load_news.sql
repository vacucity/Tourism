-- 06 Load news: gold_month_gkg.csv and gold_park_month_news.csv -> STAGING.GOLD_MONTH_GKG and
-- STAGING.GOLD_PARK_MONTH_NEWS -> DW.FACT_MONTH_GKG (one row per month, the denominator of the news shares) and
-- DW.FACT_PARK_MONTH_NEWS (one row per park x month, the grain of FACT_PARK_MONTH).
-- Rerunnable: staging is rebuilt from the staged files on every run, and the facts are loaded with MERGE, so a rerun
-- with the same files changes nothing.
-- Run 01_setup.sql and 02_load_star.sql first: the facts take park_key from DW.DIM_PARK and month_key from
-- DW.DIM_MONTH. 04_load_reservations.sql is not needed for this script.
-- Run each statement in order with Run (cursor in the statement) to see its result.
--
-- The files: gold_month_gkg.csv and gold_park_month_news.csv, written by the Databricks notebook 07_gdelt_news and
-- committed in the repository as docs/week8/news_inputs/gold_month_gkg.csv (132 rows) and
-- docs/week8/news_inputs/gold_park_month_news.csv (660 rows). Aggregates only: counts per month and per park x month.
-- A month is the UTC month of the GDELT file.
-- Upload them to the stage in Snowsight, as for gold_park_month.csv (steps at the end of 01_setup.sql):
-- 1. In the navigation menu, select Ingestion > Add Data, then Load files into a Stage.
-- 2. Select docs/week8/news_inputs/gold_month_gkg.csv and docs/week8/news_inputs/gold_park_month_news.csv from the
--    repository. The file names must be exactly gold_month_gkg.csv and gold_park_month_news.csv.
-- 3. Select the database and schema NPS_TOURISM.STAGING, then the stage NPS_STAGE. Leave the path empty. Upload.
-- To replace them with a newer export, run these REMOVEs first (without the leading --), then upload again:
-- REMOVE @NPS_TOURISM.STAGING.NPS_STAGE/gold_month_gkg.csv;
-- REMOVE @NPS_TOURISM.STAGING.NPS_STAGE/gold_park_month_news.csv;

USE ROLE SYSADMIN;
USE WAREHOUSE CLASS_WH;
USE DATABASE NPS_TOURISM;

-- The files must be on the stage: one row for gold_month_gkg.csv and one for gold_park_month_news.csv
LIST @STAGING.NPS_STAGE PATTERN = '.*(gold_month_gkg|gold_park_month_news)[.]csv';

-- 1. Staging -------------------------------------------------------------------------------------

-- Same columns, order and types as gold_month_gkg in Databricks. No column is ever NULL: 2015-01, the month before
-- the first GKG file of the scan, has 0 in every count.
CREATE OR REPLACE TABLE STAGING.GOLD_MONTH_GKG (
  month_key    INTEGER NOT NULL,
  month_start  DATE    NOT NULL,
  files_listed BIGINT  NOT NULL,
  files_ok     BIGINT  NOT NULL,
  slots        INTEGER NOT NULL,
  coverage     DOUBLE  NOT NULL,
  records      BIGINT  NOT NULL
)
COMMENT = 'Grain: one row per month. gold_month_gkg.csv loaded as is, reloaded on every run';

-- Same columns, order and types as gold_park_month_news in Databricks. The four news columns are NULL only in the
-- 5 rows of 2015-01, the month with no ok GKG file. NULL is an empty field in the CSV.
CREATE OR REPLACE TABLE STAGING.GOLD_PARK_MONTH_NEWS (
  park_code            VARCHAR(4) NOT NULL,
  month_key            INTEGER    NOT NULL,
  month_start          DATE       NOT NULL,
  news_all             BIGINT,
  news_url             BIGINT,
  news_all_per_million DOUBLE,
  news_url_per_million DOUBLE
)
COMMENT = 'Grain: one row per park x month. gold_park_month_news.csv loaded as is, reloaded on every run';

-- TRUNCATE empties each table and its record of loaded files, so the COPYs below load the files again
-- (see 02_load_star.sql). ON_ERROR = ABORT_STATEMENT: one bad row or a missing file loads nothing.
-- Results: one row for gold_month_gkg.csv with status LOADED and rows_parsed = rows_loaded = 132, then one row for
-- gold_park_month_news.csv with status LOADED and rows_parsed = rows_loaded = 660.
TRUNCATE TABLE STAGING.GOLD_MONTH_GKG;
TRUNCATE TABLE STAGING.GOLD_PARK_MONTH_NEWS;

COPY INTO STAGING.GOLD_MONTH_GKG
  FROM @STAGING.NPS_STAGE
  FILES = ('gold_month_gkg.csv')
  FILE_FORMAT = (FORMAT_NAME = 'STAGING.NPS_CSV')
  ON_ERROR = ABORT_STATEMENT;

COPY INTO STAGING.GOLD_PARK_MONTH_NEWS
  FROM @STAGING.NPS_STAGE
  FILES = ('gold_park_month_news.csv')
  FILE_FORMAT = (FORMAT_NAME = 'STAGING.NPS_CSV')
  ON_ERROR = ABORT_STATEMENT;

-- Every row of each file is in staging, once: staging_rows = distinct_keys.
-- GOLD_MONTH_GKG: 132 rows, 132 months. GOLD_PARK_MONTH_NEWS: 660 rows, 5 parks, 132 months.
-- If staging_rows is larger than distinct_keys, do not run the MERGEs: run again from the TRUNCATEs above.
SELECT
  'STAGING.GOLD_MONTH_GKG'  AS staging_table,
  COUNT(*)                  AS staging_rows,
  COUNT(DISTINCT month_key) AS distinct_keys,
  NULL                      AS parks,
  COUNT(DISTINCT month_key) AS months
FROM STAGING.GOLD_MONTH_GKG
UNION ALL
SELECT
  'STAGING.GOLD_PARK_MONTH_NEWS',
  COUNT(*),
  COUNT(DISTINCT park_code, month_key),
  COUNT(DISTINCT park_code),
  COUNT(DISTINCT month_key)
FROM STAGING.GOLD_PARK_MONTH_NEWS
ORDER BY staging_table;

-- 2. The facts -----------------------------------------------------------------------------------

-- Grain: one row per calendar month, keyed by DIM_MONTH: the 132 months 2015-01..2025-12. A month is the UTC month
-- of the GDELT file. The fact has no park: GDELT records are counted once per month, never per park.
-- It is the denominator of the news shares in FACT_PARK_MONTH_NEWS.
-- files_listed, files_ok, slots and records are additive over months. coverage is non-additive: for several months,
-- divide SUM(files_ok) by SUM(slots).
-- PRIMARY KEY and FOREIGN KEY are not enforced by Snowflake; 07_checks_news.sql tests them.
CREATE TABLE IF NOT EXISTS DW.FACT_MONTH_GKG (
  month_key    INTEGER NOT NULL,   -- DIM_MONTH
  files_listed BIGINT  NOT NULL,   -- additive (months): 15-minute GKG files in the GDELT master list
  files_ok     BIGINT  NOT NULL,   -- additive (months): files downloaded, MD5-checked and scanned
  slots        INTEGER NOT NULL,   -- additive (months): 96 x the days of the month, one file every 15 minutes
  coverage     DOUBLE  NOT NULL,   -- non-additive: files_ok / slots
  records      BIGINT  NOT NULL,   -- additive (months): well-formed GKG records in the ok files
  CONSTRAINT pk_fact_month_gkg PRIMARY KEY (month_key),
  CONSTRAINT fk_fact_gkg_month FOREIGN KEY (month_key) REFERENCES DW.DIM_MONTH (month_key)
)
COMMENT = 'Grain: one row per month (UTC month of the GDELT file). GKG files listed and ok, slots = 96 x days of the month, coverage = files_ok / slots, records = well-formed records in the ok files: the denominator of the news shares. No park: never sum over parks';

-- Grain: one row per park x month, the same grain and keys as FACT_PARK_MONTH, so the two facts join 1:1 through
-- DIM_PARK and DIM_MONTH. A month is the UTC month of the GDELT file.
-- news_all = match rows (record, URL, park); news_url = the rows whose URL path holds the park's name (rule R0).
-- The counts are additive: each match row is in exactly one park and one month, so they sum over parks and months.
-- The per-million columns are semi-additive (parks, not months): 1e6 x the count / records of FACT_MONTH_GKG in the
-- same month. In one month all parks share that denominator, so they sum over parks. Over several months, sum the
-- counts and divide by the records of FACT_MONTH_GKG summed over the months only, once, not once per park.
-- The four news columns are NULL in 2015-01 (no ok GKG file); elsewhere a park-month with no match has 0.
CREATE TABLE IF NOT EXISTS DW.FACT_PARK_MONTH_NEWS (
  park_key             INTEGER NOT NULL,   -- DIM_PARK
  month_key            INTEGER NOT NULL,   -- DIM_MONTH
  news_all             BIGINT,             -- additive: match rows (record, URL, park)
  news_url             BIGINT,             -- additive: the match rows that pass URL rule R0
  news_all_per_million DOUBLE,             -- semi-additive (parks, not months): 1e6 x news_all / records of the month
  news_url_per_million DOUBLE,             -- semi-additive (parks, not months): 1e6 x news_url / records of the month
  CONSTRAINT pk_fact_park_month_news PRIMARY KEY (park_key, month_key),
  CONSTRAINT fk_fact_news_park FOREIGN KEY (park_key) REFERENCES DW.DIM_PARK (park_key),
  CONSTRAINT fk_fact_news_month FOREIGN KEY (month_key) REFERENCES DW.DIM_MONTH (month_key)
)
COMMENT = 'Grain: one row per park x month (UTC month of the GDELT file). news_all = match rows (record, URL, park), news_url = those that pass URL rule R0; per million = 1e6 x count / records of FACT_MONTH_GKG in the month. NULL in 2015-01 (no ok GKG file)';

-- month_key comes from DIM_MONTH. LEFT JOIN: a month missing from DIM_MONTH gives month_key NULL, which NOT NULL
-- rejects, so the MERGE fails instead of loading a month the star does not have.
-- First run: inserts 132, updates 0. Rerun with the same file: inserts 0, updates 0.
MERGE INTO DW.FACT_MONTH_GKG t
USING (
  SELECT
    m.month_key,
    g.files_listed,
    g.files_ok,
    g.slots,
    g.coverage,
    g.records
  FROM STAGING.GOLD_MONTH_GKG g
  LEFT JOIN DW.DIM_MONTH m
    ON m.month_key = g.month_key
) s
ON t.month_key = s.month_key
WHEN MATCHED AND (t.files_listed IS DISTINCT FROM s.files_listed
               OR t.files_ok     IS DISTINCT FROM s.files_ok
               OR t.slots        IS DISTINCT FROM s.slots
               OR t.coverage     IS DISTINCT FROM s.coverage
               OR t.records      IS DISTINCT FROM s.records) THEN
  UPDATE SET files_listed = s.files_listed,
             files_ok     = s.files_ok,
             slots        = s.slots,
             coverage     = s.coverage,
             records      = s.records
WHEN NOT MATCHED THEN
  INSERT (month_key, files_listed, files_ok, slots, coverage, records)
  VALUES (s.month_key, s.files_listed, s.files_ok, s.slots, s.coverage, s.records);

-- park_key comes from DIM_PARK and month_key from DIM_MONTH. LEFT JOIN: a park or a month missing from the
-- dimensions gives a NULL key, which NOT NULL rejects, so the MERGE fails instead of silently dropping rows.
-- First run: inserts 660, updates 0. Rerun with the same file: inserts 0, updates 0.
MERGE INTO DW.FACT_PARK_MONTH_NEWS t
USING (
  SELECT
    p.park_key,
    m.month_key,
    g.news_all,
    g.news_url,
    g.news_all_per_million,
    g.news_url_per_million
  FROM STAGING.GOLD_PARK_MONTH_NEWS g
  LEFT JOIN DW.DIM_PARK p
    ON p.park_code = g.park_code
  LEFT JOIN DW.DIM_MONTH m
    ON m.month_key = g.month_key
) s
ON t.park_key = s.park_key AND t.month_key = s.month_key
WHEN MATCHED AND (t.news_all             IS DISTINCT FROM s.news_all
               OR t.news_url             IS DISTINCT FROM s.news_url
               OR t.news_all_per_million IS DISTINCT FROM s.news_all_per_million
               OR t.news_url_per_million IS DISTINCT FROM s.news_url_per_million) THEN
  UPDATE SET news_all             = s.news_all,
             news_url             = s.news_url,
             news_all_per_million = s.news_all_per_million,
             news_url_per_million = s.news_url_per_million
WHEN NOT MATCHED THEN
  INSERT (park_key, month_key, news_all, news_url, news_all_per_million, news_url_per_million)
  VALUES (s.park_key, s.month_key, s.news_all, s.news_url, s.news_all_per_million, s.news_url_per_million);

-- Row counts after the load: 132, 660, 132 and 660
SELECT
  (SELECT COUNT(*) FROM STAGING.GOLD_MONTH_GKG)       AS staging_gkg_rows,
  (SELECT COUNT(*) FROM STAGING.GOLD_PARK_MONTH_NEWS) AS staging_news_rows,
  (SELECT COUNT(*) FROM DW.FACT_MONTH_GKG)            AS fact_gkg_rows,
  (SELECT COUNT(*) FROM DW.FACT_PARK_MONTH_NEWS)      AS fact_news_rows;
