# Databricks notebook source
# MAGIC %md
# MAGIC # 10 Detail star: Silver -> atomic facts, a park x day fact and three dimensions
# MAGIC
# MAGIC `09_star_schema` holds the monthly star: 660 park-months. This notebook adds the detail under it. Each source
# MAGIC enters the warehouse at its finest real grain, and a park x day fact sits between the transactions and the
# MAGIC months. Visits stay monthly: the Park Service publishes them only by month.
# MAGIC
# MAGIC | Table | Grain | Built from |
# MAGIC | --- | --- | --- |
# MAGIC | `dim_date` | one row per calendar day, whole years around every referenced date | `silver_holidays` (02) |
# MAGIC | `dim_time_of_day` | one row per 15-minute UTC slot: 96 | generated |
# MAGIC | `dim_facility` | one row per Recreation.gov facility | `silver_reservations` (05) |
# MAGIC | `fact_reservation` | one row per reservation with a stay start date | `silver_reservations` (05) |
# MAGIC | `fact_news_match` | one row per (GKG record, URL, park) | `silver_gdelt_matches` (07) |
# MAGIC | `fact_gkg_file` | one row per 15-minute GKG file of the GDELT master list | `silver_gdelt_files` (07) |
# MAGIC | `fact_park_day` | one row per park x day of the months of `dim_month` | the three facts above |
# MAGIC
# MAGIC `dim_park` and `dim_month` of `09_star_schema` are reused, and its six tables stay the top of the roll-up.
# MAGIC The grain ladder: transaction or 15-minute file -> park x day -> park x month.
# MAGIC
# MAGIC The notebook runs in three steps, as 09 does:
# MAGIC 1. **Build**: each table is first built as a temporary view, `stage_<table>`.
# MAGIC 2. **Check**: the gates compare the views with Silver and with 09's monthly facts. Ten reconciliation gates prove
# MAGIC    that each atomic fact, joined back to its dimensions, gives back its Silver rows in the Silver columns it
# MAGIC    keeps (for `fact_reservation`, the rows with a stay start date), and that the facts add up, day by day and
# MAGIC    month by month, to `fact_park_month_reservations`, `fact_park_month_news` and `fact_month_gkg`. A failed gate
# MAGIC    stops the run before any table is touched.
# MAGIC 3. **Publish**: after every gate has passed, the seven tables are replaced from the views, checked against
# MAGIC    them, and given their column comments and constraints. One aggregate CSV is exported: `fact_park_day.csv`.
# MAGIC
# MAGIC Run it after `09_star_schema`, with **Run all**: every cell relies on the first one. The Silver tables of 02, 05
# MAGIC and 07 and the tables of 09 must not change while it runs. Rerunning 09 drops the foreign keys of this notebook
# MAGIC that reference `dim_park`, so always run 09, then 10. Safe to rerun: every table is replaced and every key is
# MAGIC computed from the data alone.
# MAGIC
# MAGIC `fact_reservation` is row level and private, in the same class as `silver_reservations`: it is never exported
# MAGIC and never displayed. The notebook prints gates and totals only, never a reservation, park-day or facility value.

# COMMAND ----------

from datetime import date
from pathlib import Path

import pandas as pd
from pyspark.sql import types as T

spark.sql("USE workspace.nps_tourism")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.nps_tourism.exports")
# ordered_at is a TIMESTAMP with a time zone, so HOUR(ordered_at) and TO_DATE(ordered_at) follow the session time
# zone. With UTC they give the UTC slot and the UTC date of the order; a gate below checks the date.
spark.conf.set("spark.sql.session.timeZone", "UTC")

# tests/run_notebook_local.py defines LOCAL = True and EXPORTS before it runs this cell. Local Spark has no Unity
# Catalog, so the statements that only Unity Catalog can run are skipped there, as in 09.
UNITY_CATALOG = not globals().get("LOCAL", False)
EXPORTS = Path(globals().get("EXPORTS", "/Volumes/workspace/nps_tourism/exports"))

DIMENSIONS = ["dim_date", "dim_time_of_day", "dim_facility"]
FACTS = ["fact_reservation", "fact_news_match", "fact_gkg_file", "fact_park_day"]
TABLES = DIMENSIONS + FACTS


def stage(table: str) -> str:
    """The temporary view that holds a table of this notebook until every gate has passed."""
    return f"stage_{table}"


def source(table: str) -> str:
    """Where a gate reads a table: the view for the tables of this notebook, the published table for those of 09."""
    return stage(table) if table in TABLES else table


# The columns of each Silver input, in order. A gate checks them before anything is built.
SILVER_COLUMNS = {
    "silver_reservations": [
        "reservation_key", "fiscal_year", "park_code", "facility_id", "facility_name", "product_id", "use_type",
        "inventory_type", "start_date", "end_date", "number_of_people", "total_paid", "ordered_at", "ordered_date_utc",
        "family", "updated_at", "order_updated_at", "pull_date", "_source_file"],
    "silver_gdelt_matches": [
        "record_id", "file_ts", "file_day", "month_key", "park_code", "matched_fields", "source", "url", "url_path",
        "url_rule", "tone", "themes", "shard", "pull_date"],
    "silver_gdelt_files": [
        "file_ts", "file_day", "month_key", "url", "expected_bytes", "downloaded_bytes", "decompressed_bytes", "md5_ok",
        "rows_read", "malformed_rows", "matched_rows", "status", "error", "seconds", "processed_at", "shard",
        "pull_date"],
    "silver_holidays": [
        "holiday_date", "holiday_name", "year", "month", "month_key", "day_of_week", "weekday_name",
        "three_day_weekend", "weekday_listed", "schedule_year"],
}
# The tables of 09 that this notebook reads, with their columns in order
STAR_COLUMNS = {
    "dim_park": ["park_key", "park_code", "park_name", "states"],
    "dim_month": ["month_key", "year", "month", "month_name", "quarter", "month_seq", "month_start", "days_in_month",
                  "weekend_days", "holiday_count", "three_day_weekend_count"],
    "fact_park_month_reservations": ["park_key", "month_key", "otb_complete", "camping_otb", "camping_stays",
                                     "camping_paid0_stays", "all_otb", "all_stays"],
    "fact_month_gkg": ["month_key", "files_listed", "files_ok", "slots", "coverage", "records"],
    "fact_park_month_news": ["park_key", "month_key", "news_all", "news_url", "news_all_per_million",
                             "news_url_per_million"],
}

# The keys. Unity Catalog stores PRIMARY KEY and FOREIGN KEY constraints but does not enforce them; the gates test
# them with queries. Foreign keys are named fk_<table>_<column>, so the two role-played date keys of
# fact_reservation get distinct names.
PRIMARY_KEYS = {
    "dim_date": ["date_key"],
    "dim_time_of_day": ["time_key"],
    "dim_facility": ["facility_key"],
    "fact_reservation": ["reservation_key"],
    "fact_news_match": ["record_id", "url", "park_key"],
    "fact_gkg_file": ["file_date_key", "file_time_key"],
    "fact_park_day": ["park_key", "date_key"],
}
FOREIGN_KEYS = [  # (table, column, parent table, parent column)
    ("dim_facility", "park_key", "dim_park", "park_key"),
    ("fact_reservation", "park_key", "dim_park", "park_key"),
    ("fact_reservation", "facility_key", "dim_facility", "facility_key"),
    ("fact_reservation", "start_date_key", "dim_date", "date_key"),
    ("fact_reservation", "order_date_key", "dim_date", "date_key"),
    ("fact_reservation", "order_time_key", "dim_time_of_day", "time_key"),
    ("fact_news_match", "park_key", "dim_park", "park_key"),
    ("fact_news_match", "file_date_key", "dim_date", "date_key"),
    ("fact_news_match", "file_time_key", "dim_time_of_day", "time_key"),
    ("fact_gkg_file", "file_date_key", "dim_date", "date_key"),
    ("fact_gkg_file", "file_time_key", "dim_time_of_day", "time_key"),
    ("fact_park_day", "park_key", "dim_park", "park_key"),
    ("fact_park_day", "date_key", "dim_date", "date_key"),
]
NULLABLE_KEYS = {("fact_reservation", "order_time_key")}  # NULL for the files without order times
# NOT NULL columns. Unity Catalog enforces NOT NULL on Delta tables; a gate counts the NULLs first.
NOT_NULL = {
    "dim_date": ["date_key", "calendar_date", "year", "quarter", "month", "month_key", "day_of_month", "day_of_week",
                 "day_name", "is_weekend", "fiscal_year"],
    "dim_time_of_day": ["time_key", "hour_utc", "minute_utc", "time_label"],
    "dim_facility": ["facility_key", "facility_id", "facility_name", "park_key"],
    "fact_reservation": ["reservation_key", "park_key", "facility_key", "start_date_key", "order_date_key",
                         "fiscal_year", "family", "inventory_type", "product_id", "total_paid", "lead_days", "is_otb"],
    "fact_news_match": ["record_id", "url", "park_key", "file_date_key", "file_time_key", "matched_fields",
                        "url_rule", "tone"],
    "fact_gkg_file": ["file_date_key", "file_time_key", "status", "is_ok", "records", "malformed_rows",
                      "matched_rows", "downloaded_bytes", "decompressed_bytes", "scan_seconds"],
    "fact_park_day": ["park_key", "date_key"],
}

# One comment per column, in the order of the table's columns (a gate checks both). Additive = SUM over every
# dimension; non-additive = do not sum; additive over non-NULL rows = SUM skips the NULL rows, so a sum that
# includes them is not a full count.
COLUMN_COMMENTS = {
    "dim_date": {
        "date_key": "Key: YYYYMMDD, 20250704 = 4 July 2025",
        "calendar_date": "The day. A stay date as booked, or the UTC day of an order or of a GDELT file",
        "year": "Calendar year",
        "quarter": "Calendar quarter, 1-4",
        "month": "Month number, 1-12",
        "month_key": "YYYYMM: the key of dim_month for the days of its months (no declared foreign key)",
        "day_of_month": "Day of the month, 1-31",
        "day_of_week": "1 = Sunday ... 7 = Saturday",
        "day_name": "Sun ... Sat",
        "is_weekend": "0/1 flag, 1 = Saturday or Sunday. SUM over a month = dim_month.weekend_days",
        "fiscal_year": "Federal fiscal year, October to September: 2025-10-01 is in fiscal year 2026",
        "is_holiday": "0/1 flag, 1 = observed federal holiday. NULL in a year without an OPM table. "
                      "SUM over a month = dim_month.holiday_count",
        "holiday_name": "Name of the observed federal holiday; NULL on other days",
        "three_day_weekend": "0/1 flag, 1 = a holiday on a Monday or a Friday. NULL in a year without an OPM table",
    },
    "dim_time_of_day": {
        "time_key": "Key: hour_utc x 4 + minute_utc / 15, 0-95",
        "hour_utc": "UTC hour, 0-23",
        "minute_utc": "UTC minute at the start of the slot: 0, 15, 30 or 45",
        "time_label": "HH:MM UTC, the start of the 15-minute slot",
    },
    "dim_facility": {
        "facility_key": "Surrogate key: rank of facility_id",
        "facility_id": "Natural key: Recreation.gov facility ID",
        "facility_name": "Facility name: campground, permit office or ticketed site",
        "park_key": "dim_park: the park of the facility",
    },
    "fact_reservation": {
        "reservation_key": "Degenerate key: the reservation in silver_reservations",
        "park_key": "dim_park",
        "facility_key": "dim_facility",
        "start_date_key": "dim_date: the stay start date as booked",
        "order_date_key": "dim_date: the UTC date of the order",
        "order_time_key": "dim_time_of_day: the UTC 15-minute slot of the order. NULL for a fiscal-year file "
                          "without order times",
        "fiscal_year": "Degenerate: the RIDB fiscal-year file",
        "family": "Program family of 05: camping, permit, lottery, entry_ticket and others",
        "inventory_type": "RIDB inventory type",
        "use_type": "RIDB use type of the product; NULL when the file has none",
        "product_id": "Degenerate: RIDB product ID",
        "nights": "Additive over non-NULL rows: end date - start date; NULL without an end date",
        "number_of_people": "Additive over non-NULL rows: people on the reservation",
        "total_paid": "Additive: amount paid, gross (the files have no cancellation status)",
        "lead_days": "Non-additive: start date - UTC order date, in days. Use AVG or percentiles",
        "is_otb": "Additive 0/1: ordered before 00:00 UTC on day 1 of the stay month (on the books)",
    },
    "fact_news_match": {
        "record_id": "Degenerate: GKG record ID",
        "url": "Degenerate: article URL",
        "park_key": "dim_park",
        "file_date_key": "dim_date: the UTC day of the 15-minute GDELT file",
        "file_time_key": "dim_time_of_day: the UTC slot of the file",
        "source": "Degenerate: news domain; NULL when the record has none",
        "matched_fields": "GKG fields that name the park",
        "url_rule": "Additive 0/1: the URL path holds the name of the park (rule R0). SUM = news_url",
        "tone": "Non-additive: average tone of the article in GKG. Use AVG",
    },
    "fact_gkg_file": {
        "file_date_key": "dim_date: the UTC day of the file",
        "file_time_key": "dim_time_of_day: the UTC slot of the file",
        "status": "ok, missing_on_server, md5_mismatch or error",
        "is_ok": "Additive 0/1: downloaded, MD5-checked and scanned. SUM = files_ok",
        "records": "Additive: well-formed GKG records in the file; 0 when the file is not ok",
        "malformed_rows": "Additive: rows with the wrong number of fields",
        "matched_rows": "Additive: rows of the file in fact_news_match",
        "downloaded_bytes": "Additive: bytes downloaded, zipped",
        "decompressed_bytes": "Additive: bytes after unzipping",
        "scan_seconds": "Additive: seconds the scan worker spent on the file",
    },
    "fact_park_day": {
        "park_key": "dim_park",
        "date_key": "dim_date",
        "camping_otb": "Additive: camping stays starting that day, ordered before day 1 of their month. "
                       "NULL after the last published day",
        "camping_stays": "Additive: camping stays starting that day. NULL after the last published day",
        "camping_paid0_stays": "Additive: camping stays starting that day with total_paid = 0. "
                               "NULL after the last published day",
        "all_otb": "Additive: camping_otb over every reservation family. NULL after the last published day",
        "all_stays": "Additive: camping_stays over every reservation family. NULL after the last published day",
        "camping_site_nights": "Additive: camping reservations occupying the night that starts that day. "
                               "NULL after the last published day",
        "news_all": "Additive: match rows (record, URL, park) of the GDELT files of that UTC day. "
                    "NULL on a day without an ok file",
        "news_url": "Additive: the match rows that pass rule R0. NULL on a day without an ok file",
    },
}
for table, comments in COLUMN_COMMENTS.items():  # each comment goes into a SQL literal at the end
    for column, comment in comments.items():
        assert "'" not in comment and "\\" not in comment, f"{table}.{column}: no quote or backslash in a comment"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pre-flight: the inputs
# MAGIC
# MAGIC Nothing is built until every check passes.
# MAGIC - The tables of 09 that this notebook reads exist, with 09's columns. On Unity Catalog, `dim_park` and
# MAGIC   `dim_month` have their primary keys, so the foreign keys declared at the end can reference them.
# MAGIC - Each Silver input has the columns of `SILVER_COLUMNS`, in order.

# COMMAND ----------

RUN_09 = "Run 09_star_schema first (after 03_gold, 05_reservations and 07_gdelt_news)"
missing = [t for t in STAR_COLUMNS if not spark.catalog.tableExists(t)]
assert not missing, f"tables of 09 not found: {missing}. {RUN_09}"
for table, columns in STAR_COLUMNS.items():
    got = spark.table(table).columns
    assert got == columns, f"{table}: columns {got}, expected {columns}. {RUN_09}"
for table, columns in SILVER_COLUMNS.items():
    assert spark.catalog.tableExists(table), f"{table} not found: run 02_silver, 05_reservations and 07_gdelt_news"
    got = spark.table(table).columns
    assert got == columns, f"{table}: columns {got}, expected {columns}. Update SILVER_COLUMNS and this notebook together"
if UNITY_CATALOG:
    pks = {r.constraint_name for r in spark.sql("""
        SELECT constraint_name FROM workspace.information_schema.table_constraints
        WHERE table_schema = 'nps_tourism' AND constraint_type = 'PRIMARY KEY'
          AND table_name IN ('dim_park', 'dim_month')""").collect()}
    assert pks == {"pk_dim_park", "pk_dim_month"}, f"primary keys of dim_park and dim_month: {sorted(pks)}. {RUN_09}"
    print("Unity Catalog: pk_dim_park and pk_dim_month exist")
print(f"The {len(STAR_COLUMNS)} tables of 09 and the {len(SILVER_COLUMNS)} Silver inputs have the expected columns")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Values computed once
# MAGIC
# MAGIC Four values are read from the data once, printed, and written into the views as literals, so no view has to
# MAGIC scan the 7.6 million reservations again for them:
# MAGIC - the bounds of `dim_date`: whole calendar years from the earliest to the latest stay start date, order date,
# MAGIC   GKG file day and month of `dim_month`;
# MAGIC - the timed files: the fiscal years whose file has at least one order time that is not 00:00:00 UTC. The
# MAGIC   FY2015-FY2017 files have the order date only, so their `order_time_key` is NULL, not slot 0;
# MAGIC - the last published day: September 30 of the newest fiscal year, as in 05 (its files are split by stay start);
# MAGIC - the first and last day of the months of `dim_month`.

# COMMAND ----------

lo, hi = spark.sql("""
    SELECT LEAST(r.lo, f.lo, m.lo), GREATEST(r.hi, f.hi, m.hi)
    FROM (SELECT LEAST(MIN(start_date), MIN(ordered_date_utc)) AS lo,
                 GREATEST(MAX(start_date), MAX(ordered_date_utc)) AS hi FROM silver_reservations) AS r
    CROSS JOIN (SELECT MIN(file_day) AS lo, MAX(file_day) AS hi FROM silver_gdelt_files) AS f
    CROSS JOIN (SELECT MIN(month_start) AS lo, MAX(month_start) AS hi FROM dim_month) AS m""").first()
FIRST_DAY, LAST_DAY = date(lo.year, 1, 1), date(hi.year, 12, 31)

TIMED_FILES = sorted(r.fiscal_year for r in spark.sql("""
    SELECT fiscal_year FROM silver_reservations
    WHERE start_date IS NOT NULL
    GROUP BY fiscal_year
    HAVING COUNT_IF(DATE_FORMAT(ordered_at, 'HH:mm:ss') <> '00:00:00') > 0""").collect())
TIMED_SQL = ", ".join(str(y) for y in TIMED_FILES) or "NULL"  # IN (NULL) is never true: no file is timed

LAST_FISCAL_YEAR = spark.sql("SELECT MAX(fiscal_year) FROM silver_reservations").first()[0]
LAST_KEY = LAST_FISCAL_YEAR * 100 + 9                 # 05: the newest file ends with stays starting in September
LAST_PUBLISHED_DAY = date(LAST_FISCAL_YEAR, 9, 30)
WINDOW_FIRST, WINDOW_LAST = spark.sql(
    "SELECT MIN(month_start), LAST_DAY(MAX(month_start)) FROM dim_month").first()


def key_of(day: date) -> int:
    """The date_key of a day: YYYYMMDD."""
    return day.year * 10000 + day.month * 100 + day.day


print(f"dim_date: {FIRST_DAY} .. {LAST_DAY} ({(LAST_DAY - FIRST_DAY).days + 1:,} days)")
print(f"Timed files (fiscal years with order times): {TIMED_FILES}")
print(f"Last published day: {LAST_PUBLISHED_DAY} (newest fiscal year {LAST_FISCAL_YEAR}, last month key {LAST_KEY})")
print(f"Months of dim_month: {WINDOW_FIRST} .. {WINDOW_LAST}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build: the dimensions as temporary views
# MAGIC
# MAGIC - `dim_date`: one row per day from `FIRST_DAY` to `LAST_DAY`. `date_key` = YYYYMMDD, a smart key computed from
# MAGIC   the date alone. `month_key` = `date_key DIV 100` joins `dim_month` for drill-across. There is no declared
# MAGIC   foreign key to `dim_month`, because the first and last years lie outside its 132 months; gate R10 proves that
# MAGIC   the days of each of its months add up to its calendar columns. Holidays come from `silver_holidays` (02) by a
# MAGIC   LEFT JOIN on the date. `is_holiday` and `three_day_weekend` are NULL in the years without an OPM table, where
# MAGIC   0 would claim a day without a holiday. Stay dates are calendar dates as booked; order and GDELT days are UTC
# MAGIC   days.
# MAGIC - `dim_time_of_day`: the 96 quarter-hours of a UTC day. `time_key` = hour x 4 + minute / 15. The GDELT keys are
# MAGIC   cut from the `file_ts` text, so no time zone enters them. A local-time question (7 a.m. Pacific) converts in
# MAGIC   the query, with `from_utc_timestamp`.
# MAGIC - `dim_facility`: one row per facility of `silver_reservations`. `facility_key` = the rank of `facility_id`,
# MAGIC   the rule of `park_key` in 09, so a rerun gives every facility the same key. A facility with two names or two
# MAGIC   parks gives two rows for one `facility_id`, and the gates stop the run.
# MAGIC
# MAGIC `DIV` returns a BIGINT in Spark, so the keys are cast back to INT.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW stage_dim_date AS
WITH days AS (
  SELECT EXPLODE(SEQUENCE(DATE '{FIRST_DAY}', DATE '{LAST_DAY}', INTERVAL 1 DAY)) AS calendar_date
),
covered AS (   -- the years with an OPM holiday table
  SELECT DISTINCT schedule_year AS year FROM silver_holidays
)
SELECT
  YEAR(d.calendar_date) * 10000 + MONTH(d.calendar_date) * 100 + DAY(d.calendar_date) AS date_key,
  d.calendar_date,
  YEAR(d.calendar_date)                                     AS year,
  QUARTER(d.calendar_date)                                  AS quarter,
  MONTH(d.calendar_date)                                    AS month,
  YEAR(d.calendar_date) * 100 + MONTH(d.calendar_date)      AS month_key,
  DAY(d.calendar_date)                                      AS day_of_month,
  DAYOFWEEK(d.calendar_date)                                AS day_of_week,
  DATE_FORMAT(d.calendar_date, 'EEE')                       AS day_name,
  CASE WHEN DAYOFWEEK(d.calendar_date) IN (1, 7) THEN 1 ELSE 0 END AS is_weekend,
  CASE WHEN MONTH(d.calendar_date) >= 10 THEN YEAR(d.calendar_date) + 1 ELSE YEAR(d.calendar_date) END AS fiscal_year,
  CASE WHEN h.holiday_date IS NOT NULL THEN 1 WHEN c.year IS NOT NULL THEN 0 END AS is_holiday,
  h.holiday_name,
  CASE WHEN h.holiday_date IS NOT NULL THEN h.three_day_weekend WHEN c.year IS NOT NULL THEN 0 END AS three_day_weekend
FROM days AS d
LEFT JOIN silver_holidays AS h ON h.holiday_date = d.calendar_date
LEFT JOIN covered AS c ON c.year = YEAR(d.calendar_date)
""")

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW stage_dim_time_of_day AS
# MAGIC SELECT
# MAGIC   t                                AS time_key,
# MAGIC   CAST(t DIV 4 AS INT)             AS hour_utc,
# MAGIC   (t % 4) * 15                     AS minute_utc,
# MAGIC   CONCAT(LPAD(CAST(t DIV 4 AS STRING), 2, '0'), ':', LPAD(CAST((t % 4) * 15 AS STRING), 2, '0'), ' UTC') AS time_label
# MAGIC FROM (SELECT EXPLODE(SEQUENCE(0, 95)) AS t) AS slots;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW stage_dim_facility AS
# MAGIC SELECT ROW_NUMBER() OVER (ORDER BY f.facility_id) AS facility_key, f.facility_id, f.facility_name, p.park_key
# MAGIC FROM (SELECT DISTINCT facility_id, facility_name, park_code FROM silver_reservations) AS f
# MAGIC LEFT JOIN dim_park AS p
# MAGIC   ON p.park_code = f.park_code;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build: the atomic facts
# MAGIC
# MAGIC Each atomic fact holds one row per row of its Silver table and replaces the codes with dimension keys. The joins
# MAGIC to the dimensions are LEFT JOINs, as in 09: a code missing from a dimension gives a NULL key, which the gates
# MAGIC count, instead of silently dropping the row.
# MAGIC - `fact_gkg_file`: one row per 15-minute GKG file, the audit of the 9 TB scan. `is_ok` = 1 when the file was
# MAGIC   downloaded, MD5-checked and scanned; `records` = its well-formed records, 0 when it is not ok. It has no park:
# MAGIC   it is the denominator of the news counts at day, hour and slot grain. Aggregate it before any join to a park
# MAGIC   fact.
# MAGIC - `fact_news_match`: one row per (GKG record, URL, park), the key of `silver_gdelt_matches`. A record that names
# MAGIC   two parks counts once in each, the basis of `news_all`. `(file_date_key, file_time_key)` is the drill-across
# MAGIC   key to `fact_gkg_file`. `themes` stays in Silver.
# MAGIC - `fact_reservation`: one row per reservation with a stay start date: the transaction grain. The 48,477 rows
# MAGIC   without a start date (POS and Site rows of FY2015-FY2017) stay in Silver; Gold leaves out the same rows. It
# MAGIC   keeps every analytic column of Silver. The exact order second, `updated_at`, `order_updated_at`, `pull_date`
# MAGIC   and `_source_file` stay in Silver; R1 rebuilds `end_date` as start + `nights`.
# MAGIC   - `order_date_key` and `order_time_key` are the UTC date and 15-minute slot of the order: `dim_date` and
# MAGIC     `dim_time_of_day` play the order role here. `order_time_key` is NULL for the files without order times.
# MAGIC   - `is_otb` = 1 when the order is dated before day 1 of the stay month, the rule of 05; `lead_days` = start
# MAGIC     date - order date; `nights` = end date - start date, NULL without an end date.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW stage_fact_gkg_file AS
# MAGIC SELECT
# MAGIC   d.date_key                                                                             AS file_date_key,
# MAGIC   CAST(CAST(SUBSTR(f.file_ts, 9, 2) AS INT) * 4 + CAST(SUBSTR(f.file_ts, 11, 2) AS INT) DIV 15 AS INT) AS file_time_key,
# MAGIC   f.status,
# MAGIC   CASE WHEN f.status = 'ok' THEN 1 ELSE 0 END                                            AS is_ok,
# MAGIC   CASE WHEN f.status = 'ok' THEN f.rows_read ELSE 0 END                                  AS records,
# MAGIC   f.malformed_rows,
# MAGIC   f.matched_rows,
# MAGIC   f.downloaded_bytes,
# MAGIC   f.decompressed_bytes,
# MAGIC   f.seconds                                                                              AS scan_seconds
# MAGIC FROM silver_gdelt_files AS f
# MAGIC LEFT JOIN stage_dim_date AS d
# MAGIC   ON d.date_key = CAST(SUBSTR(f.file_ts, 1, 8) AS INT);

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW stage_fact_news_match AS
# MAGIC SELECT
# MAGIC   m.record_id,
# MAGIC   m.url,
# MAGIC   p.park_key,
# MAGIC   d.date_key                                                                             AS file_date_key,
# MAGIC   CAST(CAST(SUBSTR(m.file_ts, 9, 2) AS INT) * 4 + CAST(SUBSTR(m.file_ts, 11, 2) AS INT) DIV 15 AS INT) AS file_time_key,
# MAGIC   m.source,
# MAGIC   m.matched_fields,
# MAGIC   m.url_rule,
# MAGIC   m.tone
# MAGIC FROM silver_gdelt_matches AS m
# MAGIC LEFT JOIN dim_park AS p
# MAGIC   ON p.park_code = m.park_code
# MAGIC LEFT JOIN stage_dim_date AS d
# MAGIC   ON d.date_key = CAST(SUBSTR(m.file_ts, 1, 8) AS INT);

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW stage_fact_reservation AS
SELECT
  r.reservation_key,
  p.park_key,
  fa.facility_key,
  s.date_key                                                   AS start_date_key,
  o.date_key                                                   AS order_date_key,
  CASE WHEN r.fiscal_year IN ({TIMED_SQL})
       THEN CAST(HOUR(r.ordered_at) * 4 + MINUTE(r.ordered_at) DIV 15 AS INT) END AS order_time_key,
  r.fiscal_year,
  r.family,
  r.inventory_type,
  r.use_type,
  r.product_id,
  DATEDIFF(r.end_date, r.start_date)                           AS nights,
  r.number_of_people,
  r.total_paid,
  DATEDIFF(r.start_date, r.ordered_date_utc)                   AS lead_days,
  CASE WHEN r.ordered_date_utc < MAKE_DATE(YEAR(r.start_date), MONTH(r.start_date), 1) THEN 1 ELSE 0 END AS is_otb
FROM silver_reservations AS r
LEFT JOIN dim_park AS p
  ON p.park_code = r.park_code
LEFT JOIN stage_dim_facility AS fa
  ON fa.facility_id = r.facility_id
LEFT JOIN stage_dim_date AS s
  ON s.calendar_date = r.start_date
LEFT JOIN stage_dim_date AS o
  ON o.calendar_date = r.ordered_date_utc
WHERE r.start_date IS NOT NULL
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build: fact_park_day
# MAGIC
# MAGIC One row per park x day for every day of the months of `dim_month`: the complete grid `dim_park` x those days,
# MAGIC so a day without a stay or a match has a row with 0. Its measure names are those of 09's monthly facts, one
# MAGIC level finer, so the days of a month add up to the month exactly:
# MAGIC - the five reservation counts by stay start day. `camping_otb` and `all_otb` keep the monthly definition:
# MAGIC   ordered before 00:00 UTC on day 1 of the stay's month.
# MAGIC - `camping_site_nights`: the camping reservations that occupy the night starting that day. Each camping stay
# MAGIC   with at least one night is expanded into its nights, start to start + nights - 1.
# MAGIC - The six reservation measures are NULL after the last published day: those stays are in a fiscal-year file
# MAGIC   that is not published yet, the rule of 05.
# MAGIC - `news_all`, `news_url`: match rows by the UTC day of their GDELT file. NULL on a day without an ok GKG file,
# MAGIC   the rule of 07 one level finer; 0 on other days without a match.
# MAGIC
# MAGIC `SUM` skips NULLs, and a month whose days are all NULL sums to NULL, as 09's monthly rows do.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW stage_fact_park_day AS
WITH days AS (       -- dim_park x the days of the months of dim_month
  SELECT p.park_key, d.date_key, d.calendar_date
  FROM dim_park AS p
  CROSS JOIN stage_dim_date AS d
  WHERE d.month_key IN (SELECT month_key FROM dim_month)
),
stays AS (           -- reservations by stay start day
  SELECT park_key, start_date_key AS date_key,
         COUNT_IF(family = 'camping' AND is_otb = 1)       AS camping_otb,
         COUNT_IF(family = 'camping')                      AS camping_stays,
         COUNT_IF(family = 'camping' AND total_paid = 0)   AS camping_paid0_stays,
         SUM(is_otb)                                       AS all_otb,
         COUNT(*)                                          AS all_stays
  FROM stage_fact_reservation
  GROUP BY park_key, start_date_key
),
nights AS (          -- each camping stay expanded into the nights it occupies
  SELECT park_key, night, COUNT(*) AS camping_site_nights
  FROM (SELECT f.park_key, EXPLODE(SEQUENCE(s.calendar_date, DATE_ADD(s.calendar_date, f.nights - 1))) AS night
        FROM stage_fact_reservation AS f
        JOIN stage_dim_date AS s ON s.date_key = f.start_date_key
        WHERE f.family = 'camping' AND f.nights > 0) AS n
  GROUP BY park_key, night
),
news AS (            -- match rows by the UTC day of their file
  SELECT park_key, file_date_key AS date_key, COUNT(*) AS news_all, SUM(url_rule) AS news_url
  FROM stage_fact_news_match
  GROUP BY park_key, file_date_key
),
ok_days AS (         -- the days with at least one ok GKG file
  SELECT file_date_key AS date_key
  FROM stage_fact_gkg_file
  GROUP BY file_date_key
  HAVING SUM(is_ok) > 0
)
SELECT
  d.park_key,
  d.date_key,
  CASE WHEN d.calendar_date <= DATE '{LAST_PUBLISHED_DAY}' THEN COALESCE(s.camping_otb, 0) END         AS camping_otb,
  CASE WHEN d.calendar_date <= DATE '{LAST_PUBLISHED_DAY}' THEN COALESCE(s.camping_stays, 0) END       AS camping_stays,
  CASE WHEN d.calendar_date <= DATE '{LAST_PUBLISHED_DAY}' THEN COALESCE(s.camping_paid0_stays, 0) END AS camping_paid0_stays,
  CASE WHEN d.calendar_date <= DATE '{LAST_PUBLISHED_DAY}' THEN COALESCE(s.all_otb, 0) END             AS all_otb,
  CASE WHEN d.calendar_date <= DATE '{LAST_PUBLISHED_DAY}' THEN COALESCE(s.all_stays, 0) END           AS all_stays,
  CASE WHEN d.calendar_date <= DATE '{LAST_PUBLISHED_DAY}' THEN COALESCE(n.camping_site_nights, 0) END AS camping_site_nights,
  CASE WHEN k.date_key IS NOT NULL THEN COALESCE(w.news_all, 0) END                                    AS news_all,
  CASE WHEN k.date_key IS NOT NULL THEN COALESCE(w.news_url, 0) END                                    AS news_url
FROM days AS d
LEFT JOIN stays AS s   ON s.park_key = d.park_key AND s.date_key = d.date_key
LEFT JOIN nights AS n  ON n.park_key = d.park_key AND n.night = d.calendar_date
LEFT JOIN news AS w    ON w.park_key = d.park_key AND w.date_key = d.date_key
LEFT JOIN ok_days AS k ON k.date_key = d.date_key
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check: the gates
# MAGIC
# MAGIC Every gate reads the views and the tables of this run and stops the run if it fails; no table has been touched
# MAGIC yet. Gates and totals only: no reservation, park-day or facility value is shown. The messages name the tables
# MAGIC (`fact_reservation`, ...), not their `stage_` views.
# MAGIC 1. Columns: each table has one comment per column, in order.
# MAGIC 2. Row counts: `dim_date` has every day from the first to the last, `dim_time_of_day` 96 slots, `dim_facility`
# MAGIC    one row per `facility_id`, each atomic fact the rows of its Silver table, and `fact_park_day` one row per
# MAGIC    park and day of the months of `dim_month`.
# MAGIC 3. Keys: every primary key is unique and never NULL; `facility_key` is 1, 2, ... in the order of `facility_id`;
# MAGIC    the smart keys equal a recomputation; the NOT NULL columns hold no NULL; and the documented NULLs are exact.
# MAGIC 4. No orphan keys: every value of the 13 foreign keys is in its dimension.
# MAGIC 5. Row rules: the park of a reservation is the park of its facility; `is_otb` and `lead_days` follow the dates;
# MAGIC    flags are 0 or 1; `is_ok` follows `status`; on-the-books stays are a subset of stays.
# MAGIC 6. Time zone: the session is UTC and `TO_DATE(ordered_at)` = `ordered_date_utc` in every Silver row.
# MAGIC
# MAGIC Then the ten reconciliation gates R1-R10, and the totals.

# COMMAND ----------

# Gate 1: one comment per column, in order
for table, comments in COLUMN_COMMENTS.items():
    got = spark.table(stage(table)).columns
    assert got == list(comments), f"{table}: columns {got}, comments for {list(comments)}"
print(f"Columns: the {len(TABLES)} tables have one comment for each of their "
      f"{sum(len(c) for c in COLUMN_COMMENTS.values())} columns")

# Gate 2: row counts
rows = {t: spark.table(stage(t)).count() for t in TABLES}
silver_rows, undated, facilities = spark.sql(
    "SELECT COUNT(*), COUNT_IF(start_date IS NULL), COUNT(DISTINCT facility_id) FROM silver_reservations").first()
matches = spark.table("silver_gdelt_matches").count()
files = spark.table("silver_gdelt_files").count()
parks = spark.table("dim_park").count()
facility_ids = spark.sql(f"SELECT COUNT(DISTINCT facility_id) FROM {stage('dim_facility')}").first()[0]
window_days, month_days = spark.sql(f"""
    SELECT (SELECT COUNT(*) FROM {stage('dim_date')} WHERE month_key IN (SELECT month_key FROM dim_month)),
           (SELECT SUM(days_in_month) FROM dim_month)""").first()
assert rows["dim_date"] == (LAST_DAY - FIRST_DAY).days + 1, (
    f"dim_date: {rows['dim_date']} rows, {(LAST_DAY - FIRST_DAY).days + 1} days from {FIRST_DAY} to {LAST_DAY}")
assert rows["dim_time_of_day"] == 96, f"dim_time_of_day: {rows['dim_time_of_day']} rows, expected 96"
assert rows["dim_facility"] == facility_ids == facilities, (
    f"dim_facility: {rows['dim_facility']} rows, {facility_ids} distinct facility_id, silver_reservations has "
    f"{facilities}: a facility has two names or two parks")
assert rows["fact_reservation"] == silver_rows - undated, (
    f"fact_reservation: {rows['fact_reservation']:,} rows, silver_reservations has {silver_rows - undated:,} rows "
    "with a start date")
assert rows["fact_news_match"] == matches, (
    f"fact_news_match: {rows['fact_news_match']:,} rows, silver_gdelt_matches {matches:,}")
assert rows["fact_gkg_file"] == files, f"fact_gkg_file: {rows['fact_gkg_file']:,} rows, silver_gdelt_files {files:,}"
assert window_days == month_days, f"dim_date has {window_days} days in the months of dim_month, dim_month {month_days}"
assert rows["fact_park_day"] == parks * window_days, (
    f"fact_park_day: {rows['fact_park_day']:,} rows, {parks} parks x {window_days:,} days = {parks * window_days:,}")
print("Row counts:")
for table, n in rows.items():
    print(f"  {table:<18} {n:>11,}")
print(f"  = {(LAST_DAY - FIRST_DAY).days + 1:,} days, 96 slots, {facilities} facilities, the Silver rows with a "
      f"start date ({silver_rows:,} - {undated:,} undated), {matches:,} matches, {files:,} files, "
      f"{parks} parks x {window_days:,} days")
print("For information, measured on 2026-12-01: 4,748 / 96 / 90 / 7,537,757 / 636,731 / 403,694 / 20,090")

# COMMAND ----------

# Gate 3: keys, NOT NULL columns and the documented NULLs
for table, key in PRIMARY_KEYS.items():
    n, distinct, null_keys = spark.sql(f"""
        SELECT COUNT(*), COUNT(DISTINCT {', '.join(key)}), COUNT_IF({' OR '.join(f'{c} IS NULL' for c in key)})
        FROM {stage(table)}""").first()
    assert null_keys == 0 and n == distinct, f"{table}: {n:,} rows, {distinct:,} distinct keys {key}, {null_keys:,} NULL"
facility_rows = spark.sql(
    f"SELECT facility_key, facility_id FROM {stage('dim_facility')} ORDER BY facility_key").collect()
assert [r.facility_key for r in facility_rows] == list(range(1, len(facility_rows) + 1)), "facility_key is not 1, 2, ..."
assert [r.facility_id for r in facility_rows] == sorted(r.facility_id for r in facility_rows), (
    "facility_key does not follow facility_id")
bad_dates, first, last = spark.sql(f"""
    SELECT COUNT_IF(date_key <> YEAR(calendar_date) * 10000 + MONTH(calendar_date) * 100 + DAY(calendar_date)
                    OR month_key <> date_key DIV 100 OR year <> YEAR(calendar_date) OR month <> MONTH(calendar_date)
                    OR day_of_month <> DAY(calendar_date) OR quarter <> (month + 2) DIV 3
                    OR is_weekend <> CASE WHEN day_of_week IN (1, 7) THEN 1 ELSE 0 END),
           MIN(calendar_date), MAX(calendar_date)
    FROM {stage('dim_date')}""").first()
assert bad_dates == 0, f"dim_date: {bad_dates} days whose keys or calendar columns do not follow calendar_date"
assert (first, last) == (FIRST_DAY, LAST_DAY), f"dim_date runs {first} .. {last}, expected {FIRST_DAY} .. {LAST_DAY}"
bad_slots = spark.sql(f"""
    SELECT COUNT_IF(time_key <> hour_utc * 4 + minute_utc DIV 15 OR minute_utc NOT IN (0, 15, 30, 45)
                    OR hour_utc NOT BETWEEN 0 AND 23)
    FROM {stage('dim_time_of_day')}""").first()[0]
assert bad_slots == 0, f"dim_time_of_day: {bad_slots} slots whose key does not follow hour_utc and minute_utc"
for table, columns in NOT_NULL.items():
    nulls = spark.sql(
        f"SELECT {', '.join(f'COUNT_IF({c} IS NULL) AS {c}' for c in columns)} FROM {stage(table)}").first()
    nulls = {c: n for c, n in nulls.asDict().items() if n}
    assert not nulls, f"{table}: NULLs in NOT NULL columns {nulls}"

# The documented NULLs, each exactly where its rule says
untimed_null, time_rule, nights_null = spark.sql(f"""
    SELECT COUNT_IF(order_time_key IS NULL),
           COUNT_IF((order_time_key IS NOT NULL) <> COALESCE(fiscal_year IN ({TIMED_SQL}), FALSE)),
           COUNT_IF(nights IS NULL)
    FROM {stage('fact_reservation')}""").first()
end_null = spark.sql(
    "SELECT COUNT_IF(end_date IS NULL) FROM silver_reservations WHERE start_date IS NOT NULL").first()[0]
assert time_rule == 0, f"fact_reservation: {time_rule:,} rows where order_time_key is NULL outside the untimed files or set in them"
assert nights_null == end_null, f"fact_reservation: nights NULL in {nights_null:,} rows, end_date NULL in {end_null:,}"
res_null, res_rule, news_null, news_rule = spark.sql(f"""
    WITH ok AS (SELECT file_date_key, SUM(is_ok) AS files_ok FROM {stage('fact_gkg_file')} GROUP BY file_date_key)
    SELECT COUNT_IF(p.camping_otb IS NULL),
           COUNT_IF((p.camping_otb IS NULL) <> (p.date_key > {key_of(LAST_PUBLISHED_DAY)})
                    OR (p.camping_stays IS NULL) <> (p.camping_otb IS NULL)
                    OR (p.camping_paid0_stays IS NULL) <> (p.camping_otb IS NULL)
                    OR (p.all_otb IS NULL) <> (p.camping_otb IS NULL)
                    OR (p.all_stays IS NULL) <> (p.camping_otb IS NULL)
                    OR (p.camping_site_nights IS NULL) <> (p.camping_otb IS NULL)),
           COUNT_IF(p.news_all IS NULL),
           COUNT_IF((p.news_all IS NULL) <> (COALESCE(ok.files_ok, 0) = 0) OR (p.news_url IS NULL) <> (p.news_all IS NULL))
    FROM {stage('fact_park_day')} AS p
    LEFT JOIN ok ON ok.file_date_key = p.date_key""").first()
assert res_rule == 0, f"fact_park_day: {res_rule:,} rows whose reservation measures are NULL on a published day or set after it"
assert news_rule == 0, f"fact_park_day: {news_rule:,} rows whose news is NULL on a day with an ok GKG file, or set without one"
print(f"Keys: every primary key unique and never NULL; facility_key = rank of facility_id; date_key, month_key and "
      f"time_key follow their columns; 0 NULLs in the {sum(len(c) for c in NOT_NULL.values())} NOT NULL columns")
print(f"Documented NULLs, each exactly where its rule says: order_time_key {untimed_null:,} (untimed files), nights "
      f"{nights_null:,} (no end date), fact_park_day reservation measures {res_null:,} rows (after "
      f"{LAST_PUBLISHED_DAY}), news {news_null:,} rows (days without an ok GKG file)")
print("For information, measured on 2026-12-01: 708,924 / 3,132,320 / 460 / 325")

# Gate 4: no orphan keys. LEFT ANTI JOIN keeps the rows without a dimension row, a NULL key included (except for
# order_time_key, NULL by design for the untimed files).
for table, column, parent, parent_column in FOREIGN_KEYS:
    keep = f"WHERE f.{column} IS NOT NULL" if (table, column) in NULLABLE_KEYS else ""
    orphans = spark.sql(f"""
        SELECT COUNT(*) FROM {source(table)} AS f
        LEFT ANTI JOIN {source(parent)} AS d ON d.{parent_column} = f.{column}
        {keep}""").first()[0]
    assert orphans == 0, f"{table}.{column}: {orphans:,} rows without a row in {parent}"
print(f"Orphans: 0 in each of the {len(FOREIGN_KEYS)} foreign keys")

# COMMAND ----------

# Gate 5: row rules
park_differs = spark.sql(f"""
    SELECT COUNT_IF(f.park_key <> fa.park_key)
    FROM {stage('fact_reservation')} AS f
    JOIN {stage('dim_facility')} AS fa ON fa.facility_key = f.facility_key""").first()[0]
assert park_differs == 0, f"fact_reservation: {park_differs:,} rows whose park is not the park of their facility"
otb_differs, lead_differs, negative_nights, not_flag = spark.sql(f"""
    SELECT COUNT_IF(f.is_otb <> CASE WHEN o.calendar_date < MAKE_DATE(s.year, s.month, 1) THEN 1 ELSE 0 END),
           COUNT_IF(f.lead_days <> DATEDIFF(s.calendar_date, o.calendar_date)),
           COUNT_IF(f.nights < 0),
           COUNT_IF(f.is_otb NOT IN (0, 1))
    FROM {stage('fact_reservation')} AS f
    JOIN {stage('dim_date')} AS s ON s.date_key = f.start_date_key
    JOIN {stage('dim_date')} AS o ON o.date_key = f.order_date_key""").first()
assert otb_differs == lead_differs == 0, (
    f"fact_reservation: is_otb differs from the dates in {otb_differs:,} rows, lead_days in {lead_differs:,}")
assert negative_nights == 0 and not_flag == 0, (
    f"fact_reservation: {negative_nights:,} rows with nights < 0, {not_flag:,} with is_otb not 0 or 1")
bad_rule = spark.sql(f"SELECT COUNT_IF(url_rule NOT IN (0, 1)) FROM {stage('fact_news_match')}").first()[0]
assert bad_rule == 0, f"fact_news_match: {bad_rule:,} rows with url_rule not 0 or 1"
bad_ok, ok_status, records_not_ok = spark.sql(f"""
    SELECT COUNT_IF(is_ok NOT IN (0, 1)), COUNT_IF((is_ok = 1) <> (status = 'ok')), COUNT_IF(is_ok = 0 AND records <> 0)
    FROM {stage('fact_gkg_file')}""").first()
assert bad_ok == ok_status == records_not_ok == 0, (
    f"fact_gkg_file: is_ok not 0 or 1 in {bad_ok:,} rows, not status = 'ok' in {ok_status:,}, records of a file "
    f"that is not ok in {records_not_ok:,}")
over = spark.sql(f"""
    SELECT COUNT_IF(camping_otb > camping_stays OR all_otb > all_stays OR camping_stays > all_stays)
    FROM {stage('fact_park_day')}""").first()[0]
assert over == 0, f"fact_park_day: {over:,} rows with camping_otb > camping_stays, all_otb > all_stays or camping_stays > all_stays"
print("Row rules: each reservation in the park of its facility; is_otb and lead_days follow the dates; nights >= 0; "
      "url_rule, is_ok and is_otb are 0 or 1; is_ok = 1 exactly when status = ok, and 0 records otherwise; "
      "on-the-books stays <= stays <= all stays")

# Gate 6: the time zone of the session, which HOUR(ordered_at) and TO_DATE(ordered_at) follow
zone = spark.conf.get("spark.sql.session.timeZone")
assert zone == "UTC", f"the session time zone is {zone}, expected UTC: rerun the first cell"
date_differs = spark.sql(
    "SELECT COUNT_IF(NOT (TO_DATE(ordered_at) <=> ordered_date_utc)) FROM silver_reservations").first()[0]
assert date_differs == 0, f"silver_reservations: TO_DATE(ordered_at) <> ordered_date_utc in {date_differs:,} rows"
print(f"Time zone: the session is UTC, and TO_DATE(ordered_at) = ordered_date_utc in all {silver_rows:,} Silver rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check: the reconciliation gates
# MAGIC
# MAGIC `EXCEPT ALL` compares whole rows, counts duplicates and treats two NULLs as equal: 0 rows both ways means the
# MAGIC same rows.
# MAGIC - R1: every Silver reservation is accounted for (rows with a start date + undated = Silver), and
# MAGIC   `fact_reservation` joined back to its dimensions gives the Silver rows with a start date.
# MAGIC - R2, R3: `fact_reservation` and `fact_park_day`, summed to park x month, equal `fact_park_month_reservations`.
# MAGIC - R4: the camping site-nights of `fact_park_day` equal a count of nights computed from the stay dates without
# MAGIC   expanding them, and `nights` sums to the same total as in Silver.
# MAGIC - R5: `fact_news_match` joined back gives the rows of `silver_gdelt_matches`.
# MAGIC - R6, R7: `fact_news_match` and `fact_park_day`, summed to park x month, equal `fact_park_month_news`.
# MAGIC - R8: per GKG file, the match rows of `fact_news_match` equal the `matched_rows` of `fact_gkg_file`.
# MAGIC - R9: `fact_gkg_file` joined back (with `file_ts` rebuilt from the date and the slot) gives the rows of
# MAGIC   `silver_gdelt_files` in all its columns and, summed to months, equals `fact_month_gkg`.
# MAGIC - R10: the days of `dim_date`, summed to months, equal the calendar columns of `dim_month`.

# COMMAND ----------


def rows_on_one_side(a: str, b: str) -> tuple[int, int]:
    """(rows only in query a, rows only in query b), with EXCEPT ALL both ways."""
    only_a = spark.sql(f"SELECT COUNT(*) FROM (SELECT * FROM ({a}) AS a EXCEPT ALL SELECT * FROM ({b}) AS b) AS d").first()[0]
    only_b = spark.sql(f"SELECT COUNT(*) FROM (SELECT * FROM ({b}) AS b EXCEPT ALL SELECT * FROM ({a}) AS a) AS d").first()[0]
    return only_a, only_b


def same_rows(name: str, a: str, b: str, key: list[str], columns: list[str]) -> None:
    """Assert that queries a and b give the same rows over key + columns. On a difference, one more query names the
    columns that differ: a FULL OUTER JOIN of a and b on the key, with a NULL-safe comparison per column. One query,
    not one per column, because R1 compares 7.5 million rows."""
    pick = ", ".join(key + columns)
    only_a, only_b = rows_on_one_side(f"SELECT {pick} FROM ({a}) AS q", f"SELECT {pick} FROM ({b}) AS q")
    keys_a = keys_b = 0
    differ = []
    if only_a or only_b:
        on = " AND ".join(f"x.{k} <=> y.{k}" for k in key)
        both = "x.in_a IS NOT NULL AND y.in_b IS NOT NULL"
        found = spark.sql(f"""
            SELECT COUNT_IF(y.in_b IS NULL) AS keys_only_a, COUNT_IF(x.in_a IS NULL) AS keys_only_b,
                   {', '.join(f'COUNT_IF({both} AND NOT (x.{c} <=> y.{c})) AS {c}' for c in columns)}
            FROM (SELECT {pick}, 1 AS in_a FROM ({a}) AS q) AS x
            FULL OUTER JOIN (SELECT {pick}, 1 AS in_b FROM ({b}) AS q) AS y ON {on}""").first().asDict()
        keys_a, keys_b = found["keys_only_a"], found["keys_only_b"]
        differ = [c for c in columns if found[c]]
    assert only_a == only_b == 0, (
        f"{name}: {only_a:,} rows on one side only, {only_b:,} on the other; keys on one side only: {keys_a:,} and "
        f"{keys_b:,}; columns that differ for the same key: {differ}")


# R1 Reservation conservation and lossless round trip
dated = rows["fact_reservation"]
distinct_keys = spark.sql(f"SELECT COUNT(DISTINCT reservation_key) FROM {stage('fact_reservation')}").first()[0]
assert dated + undated == silver_rows and distinct_keys == dated, (
    f"R1: fact_reservation {dated:,} + undated {undated:,} <> silver_reservations {silver_rows:,}, "
    f"or {distinct_keys:,} distinct reservation_key")
R1_COLUMNS = ["fiscal_year", "park_code", "facility_id", "facility_name", "family", "inventory_type", "use_type",
              "product_id", "start_date", "end_date", "ordered_date_utc", "order_time_key", "number_of_people",
              "total_paid"]
star_reservations = f"""
    SELECT f.reservation_key, f.fiscal_year, p.park_code, fa.facility_id, fa.facility_name, f.family, f.inventory_type,
           f.use_type, f.product_id, s.calendar_date AS start_date, DATE_ADD(s.calendar_date, f.nights) AS end_date,
           o.calendar_date AS ordered_date_utc, f.order_time_key, f.number_of_people, f.total_paid
    FROM {stage('fact_reservation')} AS f
    JOIN dim_park AS p ON p.park_key = f.park_key
    JOIN {stage('dim_facility')} AS fa ON fa.facility_key = f.facility_key
    JOIN {stage('dim_date')} AS s ON s.date_key = f.start_date_key
    JOIN {stage('dim_date')} AS o ON o.date_key = f.order_date_key"""
silver_dated = f"""
    SELECT reservation_key, fiscal_year, park_code, facility_id, facility_name, family, inventory_type, use_type,
           product_id, start_date, end_date, ordered_date_utc,
           CASE WHEN fiscal_year IN ({TIMED_SQL}) THEN CAST(HOUR(ordered_at) * 4 + MINUTE(ordered_at) DIV 15 AS INT) END
             AS order_time_key,
           number_of_people, total_paid
    FROM silver_reservations
    WHERE start_date IS NOT NULL"""
same_rows("R1 fact_reservation vs silver_reservations", star_reservations, silver_dated, ["reservation_key"], R1_COLUMNS)
print(f"R1: {dated:,} reservations + {undated:,} undated = {silver_rows:,} Silver rows; fact_reservation joined back "
      f"gives the Silver rows with a start date unchanged ({len(R1_COLUMNS) + 1} columns, EXCEPT ALL both ways: 0 rows)")

# COMMAND ----------

RES_COUNTS = ["camping_otb", "camping_stays", "camping_paid0_stays", "all_otb", "all_stays"]
monthly_reservations = f"SELECT park_key, month_key, {', '.join(RES_COUNTS)} FROM fact_park_month_reservations"

# R2 fact_reservation -> fact_park_month_reservations, all 660 rows
atomic_months = f"""
    SELECT f.park_key, d.month_key,
           COUNT_IF(f.family = 'camping' AND f.is_otb = 1)     AS camping_otb,
           COUNT_IF(f.family = 'camping')                      AS camping_stays,
           COUNT_IF(f.family = 'camping' AND f.total_paid = 0) AS camping_paid0_stays,
           SUM(f.is_otb)                                       AS all_otb,
           COUNT(*)                                            AS all_stays
    FROM {stage('fact_reservation')} AS f
    JOIN {stage('dim_date')} AS d ON d.date_key = f.start_date_key
    GROUP BY f.park_key, d.month_key"""
r2 = f"""
    WITH r AS ({atomic_months})
    SELECT m.park_key, m.month_key,
           {', '.join(f'CASE WHEN m.month_key <= {LAST_KEY} THEN COALESCE(r.{c}, 0) END AS {c}' for c in RES_COUNTS)}
    FROM fact_park_month_reservations AS m
    LEFT JOIN r ON r.park_key = m.park_key AND r.month_key = m.month_key"""
same_rows("R2 fact_reservation -> fact_park_month_reservations", r2, monthly_reservations, ["park_key", "month_key"],
          RES_COUNTS)
outside = spark.sql(f"""
    SELECT COUNT(*) FROM ({atomic_months}) AS r
    WHERE r.month_key IN (SELECT month_key FROM dim_month)
      AND NOT EXISTS (SELECT 1 FROM fact_park_month_reservations AS m
                      WHERE m.park_key = r.park_key AND m.month_key = r.month_key)""").first()[0]
assert outside == 0, f"R2: {outside} park-months of dim_month with reservations but no row in fact_park_month_reservations"
print(f"R2: fact_reservation summed to park x month = the 5 counts of fact_park_month_reservations in all its rows "
      f"(NULL after {LAST_KEY}); 0 park-months with reservations outside it")

# R3 fact_park_day -> fact_park_month_reservations
r3 = f"""
    SELECT p.park_key, d.month_key, {', '.join(f'SUM(p.{c}) AS {c}' for c in RES_COUNTS)}
    FROM {stage('fact_park_day')} AS p
    JOIN {stage('dim_date')} AS d ON d.date_key = p.date_key
    GROUP BY p.park_key, d.month_key"""
same_rows("R3 fact_park_day -> fact_park_month_reservations", r3, monthly_reservations, ["park_key", "month_key"],
          RES_COUNTS)
print("R3: fact_park_day summed to park x month = the 5 counts of fact_park_month_reservations, NULL months included")

# R4 camping site-nights: the expanded nights of fact_park_day = the nights computed from the dates. fact_park_day
# holds the published days of the months of dim_month, so the nights are counted from WINDOW_FIRST to the earlier of
# LAST_PUBLISHED_DAY and WINDOW_LAST. nights IS NOT NULL leaves the open-ended stays out explicitly; the test
# DATE_ADD(start, nights) > WINDOW_FIRST is NULL for them, so it drops them too. A formula that kept them would count
# them to the last night, because LEAST and GREATEST skip NULLs.
last_night = min(LAST_PUBLISHED_DAY, WINDOW_LAST)
site_nights = spark.sql(f"SELECT SUM(camping_site_nights) FROM {stage('fact_park_day')}").first()[0]
from_dates = spark.sql(f"""
    SELECT SUM(DATEDIFF(LEAST(DATE_ADD(s.calendar_date, f.nights), DATE_ADD(DATE '{last_night}', 1)),
                        GREATEST(s.calendar_date, DATE '{WINDOW_FIRST}')))
    FROM {stage('fact_reservation')} AS f
    JOIN {stage('dim_date')} AS s ON s.date_key = f.start_date_key
    WHERE f.family = 'camping' AND f.nights IS NOT NULL
      AND DATE_ADD(s.calendar_date, f.nights) > DATE '{WINDOW_FIRST}'
      AND s.calendar_date <= DATE '{last_night}'""").first()[0]
fact_nights, silver_nights = spark.sql(f"""
    SELECT (SELECT SUM(nights) FROM {stage('fact_reservation')} WHERE family = 'camping'),
           (SELECT SUM(DATEDIFF(end_date, start_date)) FROM silver_reservations
            WHERE family = 'camping' AND start_date IS NOT NULL)""").first()
assert site_nights == from_dates, f"R4: camping_site_nights sum {site_nights}, from the stay dates {from_dates}"
assert fact_nights == silver_nights, f"R4: camping nights {fact_nights} in fact_reservation, {silver_nights} in Silver"
print(f"R4: camping site-nights {WINDOW_FIRST} .. {last_night} = {site_nights:,}, the same from the stay dates; "
      f"camping nights {fact_nights:,} = Silver")

# COMMAND ----------

# R5 News conservation and round trip
url_sum, silver_url = spark.sql(f"""
    SELECT (SELECT SUM(url_rule) FROM {stage('fact_news_match')}),
           (SELECT COUNT_IF(url_rule = 1) FROM silver_gdelt_matches)""").first()
assert rows["fact_news_match"] == matches and url_sum == silver_url, (
    f"R5: fact_news_match {rows['fact_news_match']:,} rows, SUM(url_rule) {url_sum:,}; silver_gdelt_matches "
    f"{matches:,} rows, url_rule = 1 in {silver_url:,}")
star_matches = f"""
    SELECT f.record_id, f.url, p.park_code,
           CAST(f.file_date_key AS STRING) || LPAD(CAST(t.hour_utc AS STRING), 2, '0')
             || LPAD(CAST(t.minute_utc AS STRING), 2, '0') || '00' AS file_ts,
           f.source, f.matched_fields, f.url_rule, f.tone
    FROM {stage('fact_news_match')} AS f
    JOIN dim_park AS p ON p.park_key = f.park_key
    JOIN {stage('dim_time_of_day')} AS t ON t.time_key = f.file_time_key"""
same_rows("R5 fact_news_match vs silver_gdelt_matches", star_matches, "SELECT * FROM silver_gdelt_matches",
          ["record_id", "url", "park_code"], ["file_ts", "source", "matched_fields", "url_rule", "tone"])
print(f"R5: {matches:,} match rows, {url_sum:,} pass rule R0; fact_news_match joined back gives silver_gdelt_matches "
      "unchanged (8 columns, EXCEPT ALL both ways: 0 rows)")

# R6 fact_news_match -> fact_park_month_news, all 4 measures (same formula on the same integers as 07)
NEWS_COLUMNS = ["news_all", "news_url", "news_all_per_million", "news_url_per_million"]
r6 = f"""
    WITH c AS (
      SELECT f.park_key, d.month_key, COUNT(*) AS news_all, SUM(f.url_rule) AS news_url
      FROM {stage('fact_news_match')} AS f
      JOIN {stage('dim_date')} AS d ON d.date_key = f.file_date_key
      GROUP BY f.park_key, d.month_key)
    SELECT m.park_key, m.month_key,
           CASE WHEN k.files_ok > 0 THEN COALESCE(c.news_all, 0) END                              AS news_all,
           CASE WHEN k.files_ok > 0 THEN COALESCE(c.news_url, 0) END                              AS news_url,
           CASE WHEN k.files_ok > 0 THEN TRY_DIVIDE(1e6 * COALESCE(c.news_all, 0), k.records) END AS news_all_per_million,
           CASE WHEN k.files_ok > 0 THEN TRY_DIVIDE(1e6 * COALESCE(c.news_url, 0), k.records) END AS news_url_per_million
    FROM fact_park_month_news AS m
    JOIN fact_month_gkg AS k ON k.month_key = m.month_key
    LEFT JOIN c ON c.park_key = m.park_key AND c.month_key = m.month_key"""
same_rows("R6 fact_news_match -> fact_park_month_news", r6, "SELECT * FROM fact_park_month_news",
          ["park_key", "month_key"], NEWS_COLUMNS)
print("R6: fact_news_match summed to park x month = the 4 columns of fact_park_month_news, per million included")

# R7 fact_park_day news -> fact_park_month_news
r7 = f"""
    SELECT p.park_key, d.month_key, SUM(p.news_all) AS news_all, SUM(p.news_url) AS news_url
    FROM {stage('fact_park_day')} AS p
    JOIN {stage('dim_date')} AS d ON d.date_key = p.date_key
    GROUP BY p.park_key, d.month_key"""
same_rows("R7 fact_park_day -> fact_park_month_news", r7, "SELECT * FROM fact_park_month_news",
          ["park_key", "month_key"], ["news_all", "news_url"])
lost = spark.sql(f"""
    SELECT COUNT(*) FROM {stage('fact_news_match')} AS f
    JOIN {stage('fact_park_day')} AS p ON p.park_key = f.park_key AND p.date_key = f.file_date_key
    WHERE p.news_all IS NULL""").first()[0]
assert lost == 0, f"R7: {lost:,} match rows on park-days whose news is NULL"
print("R7: fact_park_day summed to park x month = news_all and news_url of fact_park_month_news, NULL months "
      "included; 0 match rows on a day with NULL news")

# R8 fact_news_match <-> fact_gkg_file, per file
no_file, count_differs, not_ok = spark.sql(f"""
    WITH m AS (
      SELECT file_date_key, file_time_key, COUNT(*) AS n
      FROM {stage('fact_news_match')}
      GROUP BY file_date_key, file_time_key)
    SELECT COUNT_IF(g.file_date_key IS NULL),
           COUNT_IF(g.file_date_key IS NOT NULL AND COALESCE(m.n, 0) <> g.matched_rows),
           COUNT_IF(m.n > 0 AND g.is_ok = 0)
    FROM m
    FULL OUTER JOIN {stage('fact_gkg_file')} AS g
      ON g.file_date_key = m.file_date_key AND g.file_time_key = m.file_time_key""").first()
assert no_file == 0, f"R8: {no_file:,} GKG files with match rows have no row in fact_gkg_file"
assert count_differs == 0, f"R8: {count_differs:,} files whose match rows differ from matched_rows"
assert not_ok == 0, f"R8: {not_ok:,} files with match rows are not ok"
print(f"R8: in all {files:,} files, the match rows of fact_news_match = matched_rows of fact_gkg_file; every file "
      "with a match is in fact_gkg_file and ok")

# COMMAND ----------

# R9 fact_gkg_file conservation, round trip and roll-up to fact_month_gkg (132 months; 2015-01 = 0, never NULL)
assert rows["fact_gkg_file"] == files, f"R9: fact_gkg_file {rows['fact_gkg_file']:,} rows, silver_gdelt_files {files:,}"
GKG_COLUMNS = ["status", "is_ok", "records", "malformed_rows", "matched_rows", "downloaded_bytes", "decompressed_bytes",
               "scan_seconds"]
star_files = f"""
    SELECT CAST(g.file_date_key AS STRING) || LPAD(CAST(t.hour_utc AS STRING), 2, '0')
             || LPAD(CAST(t.minute_utc AS STRING), 2, '0') || '00' AS file_ts,
           g.status, g.is_ok, g.records, g.malformed_rows, g.matched_rows, g.downloaded_bytes, g.decompressed_bytes,
           g.scan_seconds
    FROM {stage('fact_gkg_file')} AS g
    JOIN {stage('dim_time_of_day')} AS t ON t.time_key = g.file_time_key"""
silver_file_rows = """
    SELECT file_ts, status, CASE WHEN status = 'ok' THEN 1 ELSE 0 END AS is_ok,
           CASE WHEN status = 'ok' THEN rows_read ELSE 0 END AS records, malformed_rows, matched_rows,
           downloaded_bytes, decompressed_bytes, seconds AS scan_seconds
    FROM silver_gdelt_files"""
same_rows("R9 fact_gkg_file vs silver_gdelt_files", star_files, silver_file_rows, ["file_ts"], GKG_COLUMNS)
r9 = f"""
    WITH g AS (
      SELECT d.month_key, COUNT(*) AS files_listed, SUM(g.is_ok) AS files_ok, SUM(g.records) AS records
      FROM {stage('fact_gkg_file')} AS g
      JOIN {stage('dim_date')} AS d ON d.date_key = g.file_date_key
      GROUP BY d.month_key),
    s AS (
      SELECT month_key, CAST(96 * COUNT(*) AS INT) AS slots FROM {stage('dim_date')} GROUP BY month_key)
    SELECT m.month_key, COALESCE(g.files_listed, 0) AS files_listed, COALESCE(g.files_ok, 0) AS files_ok, s.slots,
           COALESCE(g.files_ok, 0) / s.slots AS coverage, COALESCE(g.records, 0) AS records
    FROM dim_month AS m
    JOIN s ON s.month_key = m.month_key
    LEFT JOIN g ON g.month_key = m.month_key"""
same_rows("R9 fact_gkg_file -> fact_month_gkg", r9, "SELECT * FROM fact_month_gkg", ["month_key"],
          ["files_listed", "files_ok", "slots", "coverage", "records"])
print(f"R9: fact_gkg_file has the {files:,} rows of silver_gdelt_files; joined back it gives them unchanged "
      f"({len(GKG_COLUMNS) + 1} columns, file_ts rebuilt from the date and the slot, EXCEPT ALL both ways: 0 rows); "
      "summed to months it equals fact_month_gkg in all 6 columns")

# R10 dim_date conforms to dim_month
r10 = f"""
    SELECT month_key, MIN(calendar_date) AS month_start, CAST(COUNT(*) AS INT) AS days_in_month,
           CAST(SUM(is_weekend) AS INT) AS weekend_days, CAST(SUM(is_holiday) AS BIGINT) AS holiday_count,
           CAST(SUM(three_day_weekend) AS BIGINT) AS three_day_weekend_count
    FROM {stage('dim_date')}
    WHERE month_key IN (SELECT month_key FROM dim_month)
    GROUP BY month_key"""
CALENDAR = ["month_start", "days_in_month", "weekend_days", "holiday_count", "three_day_weekend_count"]
same_rows("R10 dim_date -> dim_month", r10, "SELECT * FROM dim_month", ["month_key"], CALENDAR)
holidays_days, holidays_listed = spark.sql(f"""
    SELECT (SELECT SUM(is_holiday) FROM {stage('dim_date')} WHERE month_key IN (SELECT month_key FROM dim_month)),
           (SELECT COUNT(*) FROM silver_holidays WHERE month_key IN (SELECT month_key FROM dim_month))""").first()
assert holidays_days == holidays_listed, (
    f"R10: {holidays_days} holiday days in dim_date, {holidays_listed} holidays in silver_holidays in the same months")
print(f"R10: the days of dim_date summed to months = the calendar columns of dim_month in all its months; "
      f"{holidays_days} holidays, none lost or doubled by the join")

# COMMAND ----------

# Totals: the additive sums of each fact equal the same sums in Silver; then the totals for the slides. No
# reservation, park-day or facility value is printed.
fact_res = spark.sql(f"""
    SELECT SUM(number_of_people), SUM(total_paid), SUM(nights)
    FROM {stage('fact_reservation')}""").first()
silver_res = spark.sql("""
    SELECT SUM(number_of_people), SUM(total_paid), SUM(DATEDIFF(end_date, start_date))
    FROM silver_reservations WHERE start_date IS NOT NULL""").first()
assert tuple(fact_res) == tuple(silver_res), "fact_reservation: SUM(number_of_people, total_paid, nights) differ from Silver"
FILE_SUMS = ["records", "malformed_rows", "matched_rows", "downloaded_bytes", "decompressed_bytes"]
fact_files = spark.sql(f"SELECT {', '.join(f'SUM({c})' for c in FILE_SUMS)} FROM {stage('fact_gkg_file')}").first()
silver_files = spark.sql("""
    SELECT SUM(CASE WHEN status = 'ok' THEN rows_read ELSE 0 END), SUM(malformed_rows), SUM(matched_rows),
           SUM(downloaded_bytes), SUM(decompressed_bytes)
    FROM silver_gdelt_files""").first()
assert tuple(fact_files) == tuple(silver_files), f"fact_gkg_file sums {tuple(fact_files)}, Silver {tuple(silver_files)}"
print("Totals: SUM(number_of_people), SUM(total_paid) and SUM(nights) of fact_reservation = Silver; the sums of "
      f"{', '.join(FILE_SUMS)} of fact_gkg_file = Silver")

wf, wl, lp = key_of(WINDOW_FIRST), key_of(WINDOW_LAST), key_of(last_night)  # the published days of dim_month (R4)
t = spark.sql(f"""
    SELECT
      (SELECT COUNT(*) FROM {stage('fact_reservation')}),
      (SELECT COUNT_IF(start_date_key BETWEEN {wf} AND {lp}) FROM {stage('fact_reservation')}),
      (SELECT COUNT(*) FROM {stage('fact_news_match')}),
      (SELECT COUNT_IF(file_date_key BETWEEN {wf} AND {wl}) FROM {stage('fact_news_match')}),
      (SELECT COUNT(*) FROM {stage('fact_gkg_file')}),
      (SELECT COUNT_IF(file_date_key BETWEEN {wf} AND {wl}) FROM {stage('fact_gkg_file')}),
      (SELECT SUM(records) FROM {stage('fact_gkg_file')}),
      (SELECT SUM(CASE WHEN file_date_key BETWEEN {wf} AND {wl} THEN records ELSE 0 END) FROM {stage('fact_gkg_file')}),
      (SELECT SUM(downloaded_bytes) FROM {stage('fact_gkg_file')}),
      (SELECT SUM(decompressed_bytes) FROM {stage('fact_gkg_file')})""").first()
print(f"{'':<34} {'all':>18} {'in the months of dim_month':>28}")
print(f"{'reservations (stays)':<34} {t[0]:>18,} {t[1]:>28,}")
print(f"{'news match rows':<34} {t[2]:>18,} {t[3]:>28,}")
print(f"{'GKG files listed':<34} {t[4]:>18,} {t[5]:>28,}")
print(f"{'GKG records in the ok files':<34} {t[6]:>18,} {t[7]:>28,}")
print(f"{'camping site-nights':<34} {'':>18} {site_nights:>28,}")
print(f"Scanned: {t[8] / 1e12:.2f} TB downloaded, {t[9] / 1e12:.2f} TB decompressed")
print("For information, measured on 2026-12-01: reservations 7,537,757 (7,521,456), matches 636,731 (612,919), files "
      "403,694 (373,743), records 735,225,688 (703,098,249), camping site-nights 6,120,109")
print("Every gate passed: the tables are published below")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Publish: replace the tables
# MAGIC
# MAGIC Reached only when every gate has passed.
# MAGIC 1. On each existing table of this notebook, drop the foreign keys of the previous run by name, then the primary
# MAGIC    key with `CASCADE`, dimensions first. Dropping the foreign keys by name also removes the ones that reference
# MAGIC    `dim_park` of 09, which no CASCADE here reaches. `CREATE OR REPLACE` then meets no constraint of the previous
# MAGIC    run. On the first run the tables do not exist yet.
# MAGIC 2. Replace each table from its view, with its table comment.
# MAGIC 3. Check that each table holds exactly the rows of its view: `EXCEPT ALL` both ways returns 0 rows.
# MAGIC
# MAGIC Unlike a failed gate, a failure in this part can leave the tables without their keys, and some of them already
# MAGIC replaced. Fix the cause and run again: a passing run rebuilds everything.

# COMMAND ----------

if UNITY_CATALOG:
    existing = [t for t in TABLES if spark.catalog.tableExists(t)]
    for table, column, _, _ in FOREIGN_KEYS:
        if table in existing:
            spark.sql(f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS fk_{table}_{column}")
    for table in existing:  # dimensions first: their CASCADE drops every foreign key that references them
        spark.sql(f"ALTER TABLE {table} DROP PRIMARY KEY IF EXISTS CASCADE")
    print(f"Foreign keys dropped by name and DROP PRIMARY KEY IF EXISTS CASCADE run on the {len(existing)} existing "
          f"tables {existing}")
else:
    print("LOCAL: no Unity Catalog, no constraint to drop")

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE dim_date
# MAGIC COMMENT 'Grain: one row per calendar day, whole years around every referenced date. date_key = YYYYMMDD. Role-played as stay start, order, GDELT file and park day. Holidays from silver_holidays'
# MAGIC AS SELECT * FROM stage_dim_date;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE dim_time_of_day
# MAGIC COMMENT 'Grain: one row per 15-minute UTC slot of a day (96). time_key = hour_utc x 4 + minute_utc / 15'
# MAGIC AS SELECT * FROM stage_dim_time_of_day;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE dim_facility
# MAGIC COMMENT 'Grain: one row per Recreation.gov facility in the five parks. facility_key = rank of facility_id. Type 1: the current values of silver_reservations'
# MAGIC AS SELECT * FROM stage_dim_facility;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE fact_reservation
# MAGIC COMMENT 'Grain: one row per RIDB reservation with a stay start date (transaction grain). Row level, private: never exported. Counts are gross; on the books = ordered before 00:00 UTC on day 1 of the stay month'
# MAGIC AS SELECT * FROM stage_fact_reservation;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE fact_news_match
# MAGIC COMMENT 'Grain: one row per (GKG record, URL, park) of silver_gdelt_matches. A record that names two parks counts once in each. (file_date_key, file_time_key) joins fact_gkg_file'
# MAGIC AS SELECT * FROM stage_fact_news_match;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE fact_gkg_file
# MAGIC COMMENT 'Grain: one row per 15-minute GKG file of the GDELT master list: the audit of the scan and the denominator of the news counts. No park: aggregate it before any join to a park fact'
# MAGIC AS SELECT * FROM stage_fact_gkg_file;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE fact_park_day
# MAGIC COMMENT 'Grain: one row per park x day of the months of dim_month. The measures of 09 monthly facts one level finer, plus camping site-nights; the days of a month sum to the month. Reservation measures NULL after the last published day, news NULL on a day without an ok GKG file'
# MAGIC AS SELECT * FROM stage_fact_park_day;

# COMMAND ----------

# Each published table holds exactly the rows of its view
for table in TABLES:
    columns = spark.table(stage(table)).columns
    assert spark.table(table).columns == columns, f"{table}: columns {spark.table(table).columns}, view {columns}"
    only_view, only_table = rows_on_one_side(f"SELECT * FROM {stage(table)}", f"SELECT * FROM {table}")
    assert only_view == only_table == 0, f"{table}: {only_view:,} rows only in the view, {only_table:,} only in the table"
print(f"Published: the {len(TABLES)} tables hold exactly the rows of their views (EXCEPT ALL both ways: 0 rows)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Constraints and column comments (Unity Catalog)
# MAGIC
# MAGIC Declared on the published tables, as in 09:
# MAGIC - a comment on every column, with the additivity of each measure;
# MAGIC - NOT NULL on the `NOT_NULL` columns (enforced: Delta rejects a later write with a NULL there);
# MAGIC - 7 PRIMARY KEYs and 13 FOREIGN KEYs, informational: Unity Catalog stores them but does not enforce them, and
# MAGIC   gates 3 and 4 are the tests. `dim_date.month_key` has no foreign key to `dim_month`; gate R10 checks it.
# MAGIC
# MAGIC The last cell reads them back from `information_schema`.

# COMMAND ----------

if UNITY_CATALOG:
    for table, comments in COLUMN_COMMENTS.items():
        for column, comment in comments.items():
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN {column} COMMENT '{comment}'")
    for table, columns in NOT_NULL.items():
        for column in columns:
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN {column} SET NOT NULL")
    for table, key in PRIMARY_KEYS.items():  # dimensions first: a foreign key needs the primary key of its parent
        spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT pk_{table} PRIMARY KEY ({', '.join(key)})")
    for table, column, parent, parent_column in FOREIGN_KEYS:
        spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT fk_{table}_{column} "
                  f"FOREIGN KEY ({column}) REFERENCES {parent} ({parent_column})")
    print(f"Declared: {sum(len(c) for c in COLUMN_COMMENTS.values())} column comments, "
          f"{sum(len(c) for c in NOT_NULL.values())} NOT NULL columns, {len(PRIMARY_KEYS)} primary keys, "
          f"{len(FOREIGN_KEYS)} foreign keys")
else:
    print("LOCAL: no Unity Catalog; column comments, NOT NULL, primary and foreign keys not declared")

# COMMAND ----------

# Read back from information_schema: the comments, the NOT NULL columns and the constraints of the 7 tables
if UNITY_CATALOG:
    names = ", ".join(f"'{t}'" for t in TABLES)
    catalog_columns = {(r.table_name, r.column_name): (r.comment, r.is_nullable) for r in spark.sql(f"""
        SELECT table_name, column_name, comment, is_nullable FROM workspace.information_schema.columns
        WHERE table_schema = 'nps_tourism' AND table_name IN ({names})""").collect()}
    expected = {(t, c): (comment, "NO" if c in NOT_NULL[t] else "YES")
                for t, comments in COLUMN_COMMENTS.items() for c, comment in comments.items()}
    differ = sorted(k for k in catalog_columns.keys() | expected.keys() if catalog_columns.get(k) != expected.get(k))
    assert not differ, f"information_schema.columns differs from COLUMN_COMMENTS / NOT_NULL in {differ}"
    constraints = spark.sql(f"""
        SELECT constraint_type, enforced, COUNT(*) AS n FROM workspace.information_schema.table_constraints
        WHERE table_schema = 'nps_tourism' AND table_name IN ({names})
        GROUP BY constraint_type, enforced""").collect()
    by_type = {}
    for r in constraints:
        by_type[r.constraint_type] = by_type.get(r.constraint_type, 0) + r.n
    assert by_type == {"PRIMARY KEY": len(PRIMARY_KEYS), "FOREIGN KEY": len(FOREIGN_KEYS)}, (
        f"information_schema.table_constraints: {by_type}")
    print(f"information_schema: {len(catalog_columns)} columns with their comments and NOT NULL as declared")
    for r in constraints:
        print(f"  {r.constraint_type}: {r.n}, enforced = {r.enforced}")
else:
    print("LOCAL: no information_schema to read back")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Export: fact_park_day.csv
# MAGIC
# MAGIC The only file this notebook writes. Same rules as `05_reservations` and `07_gdelt_news`: one header row, NULL
# MAGIC as an empty field, whole numbers without `.0`, `\n` line ends, and a read-back check against the table.
# MAGIC `fact_park_day.csv` holds the 11 columns `park_key`, `park_code`, `date_key` and the eight counts, ordered by
# MAGIC `park_key`, `date_key`: park x day counts of stays, site-nights and news matches, with no order date and no
# MAGIC amount paid. That is an aggregate in the same class as the committed campground x month counts of 05.
# MAGIC `tests/check_detail_star.py compare-export` recomputes it from the private pull and `data/landing` without
# MAGIC Spark. Safe to rerun: the file is overwritten.
# MAGIC
# MAGIC `fact_reservation` is row level: it has no export, as `silver_reservations` has none.

# COMMAND ----------

INTEGER_TYPES = (T.ByteType, T.ShortType, T.IntegerType, T.LongType)


def export(query: str, order_by: list[str], csv_name: str) -> None:
    """Write an aggregate query result to one CSV in the exports Volume, then read the file back."""
    df = spark.sql(query)
    pdf = df.toPandas().sort_values(order_by, ignore_index=True)
    # toPandas() turns an integer column with NULLs into floats; Int64 keeps whole numbers and writes NULL as ""
    for field in df.schema.fields:
        if isinstance(field.dataType, INTEGER_TYPES):
            pdf[field.name] = pdf[field.name].astype("Int64")
    path = EXPORTS / csv_name
    pdf.to_csv(path, index=False, lineterminator="\n")
    print(f"{len(pdf)} rows, {path.stat().st_size:,} bytes: {path}")

    # Read the file back as text: same columns in the same order, same row count,
    # and an empty field exactly where the table has NULL
    check = pd.read_csv(path, dtype=str, keep_default_na=False)
    null_counts = ", ".join(f"COUNT(*) - COUNT({c}) AS {c}" for c in df.columns)
    table_nulls = spark.sql(f"SELECT {null_counts} FROM ({query}) AS q").first().asDict()
    file_nulls = {c: int((check[c] == "").sum()) for c in check.columns}
    assert list(check.columns) == df.columns, "column names or order differ from the table"
    assert len(check) == df.count(), "row count differs from the table"
    assert file_nulls == table_nulls, f"NULL counts differ: file {file_nulls}, table {table_nulls}"
    print("Columns with NULLs (file = table):", {c: n for c, n in file_nulls.items() if n})


export("""SELECT f.park_key, p.park_code, f.date_key, f.camping_otb, f.camping_stays, f.camping_paid0_stays,
                 f.all_otb, f.all_stays, f.camping_site_nights, f.news_all, f.news_url
          FROM fact_park_day AS f JOIN dim_park AS p ON p.park_key = f.park_key""",
       ["park_key", "date_key"], "fact_park_day.csv")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Download the file
# MAGIC
# MAGIC 1. In the left sidebar, click **Catalog**, then open **workspace > nps_tourism > Volumes > exports**.
# MAGIC 2. For `fact_park_day.csv`, click the kebab menu (three dots), then **Download file**. If the browser adds ` (1)`
# MAGIC    to the name, rename the file back.
# MAGIC 3. From the repository root, compare it with a recomputation from the private pull and `data/landing`, with
# MAGIC    `<folder>` the folder that holds it (the last line must be `RESULT: fact_park_day.csv matches the
# MAGIC    recomputation`):
# MAGIC
# MAGIC    ```
# MAGIC    uv run --no-project --python 3.12 --with duckdb==2.0.0 --with pandas==2.2.3 --with numpy==2.1.3 python -I tests/check_detail_star.py compare-export --export <folder>/fact_park_day.csv
# MAGIC    ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## The grain ladder
# MAGIC
# MAGIC | Level | Reservations | News | GDELT scan | Visits |
# MAGIC | --- | --- | --- | --- | --- |
# MAGIC | Transaction or 15-minute file | `fact_reservation` | `fact_news_match` | `fact_gkg_file` | not published |
# MAGIC | Park x day | `fact_park_day` | `fact_park_day` | (sum `fact_gkg_file` by day) | not published |
# MAGIC | Park x month (09) | `fact_park_month_reservations` | `fact_park_month_news` | `fact_month_gkg` | `fact_park_month` |
# MAGIC
# MAGIC Each step up is a `GROUP BY`, and the gates prove the steps against the months of 09: the atomic facts sum to
# MAGIC them (R2, R6, R9), and so do the days of `fact_park_day` (R3, R7). The site-nights, which have no monthly
# MAGIC fact, are checked against the stay dates (R4). Day by day, `tests/check_detail_star.py compare-export`
# MAGIC recomputes `fact_park_day.csv` without Spark. The dimensions conform: `dim_park` is shared by every level, and
# MAGIC `dim_date.month_key` is the key of `dim_month` for the days of its 132 months (R10); the days of 2014 and 2026
# MAGIC have no `dim_month` row.
# MAGIC
# MAGIC How to aggregate each measure:
# MAGIC - Counts of rows, `SUM` over any dimension: stays = `COUNT(*)` of `fact_reservation`, matches = `COUNT(*)` of
# MAGIC   `fact_news_match`, files listed = `COUNT(*)` of `fact_gkg_file`; and every count of `fact_park_day`.
# MAGIC - `is_otb`, `url_rule`, `is_ok`: 0/1 flags, `SUM` counts the rows that have them (`SUM(url_rule)` = `news_url`,
# MAGIC   `SUM(is_ok)` = `files_ok`). `is_otb` keeps the monthly cut, day 1 of the stay month, at every grain.
# MAGIC - `nights`, `number_of_people`: `SUM` over the non-NULL rows; `COUNT(nights)` says how many rows the sum covers.
# MAGIC - `total_paid`: `SUM`, gross. `lead_days` and `tone`: `AVG`, `MIN`, `MAX` or percentiles, never `SUM`.
# MAGIC - `records`, `malformed_rows`, `matched_rows`, the bytes and `scan_seconds` of `fact_gkg_file`: `SUM`, but the
# MAGIC   table has no park. Sum it by day, hour or month first, then join to a park fact; joining first counts each
# MAGIC   file once per park row.
# MAGIC - News per million records at any grain: `1e6 * SUM(news_url) / SUM(records)`, each summed at the same grain
# MAGIC   first (matches by day from `fact_park_day` or `fact_news_match`, records by day from `fact_gkg_file`).
# MAGIC - `camping_site_nights`: `SUM` over days gives site-nights of a period; over parks, site-nights of the parks.
# MAGIC   It counts a stay once per night it occupies, so it measures occupancy, not arrivals: do not add it to
# MAGIC   `camping_stays` or compare the two as if they were the same count.
# MAGIC - The six reservation counts of `fact_park_day` are NULL after the last published day and the news counts on
# MAGIC   days without an ok GKG file. `SUM` skips NULLs, so a total over such days is not a full count; a month whose
# MAGIC   days are all NULL sums to NULL, as its row in 09 is.
# MAGIC - Hour and slot: `order_time_key` and `file_time_key` are UTC. For local time, rebuild the timestamp from the
# MAGIC   date and the slot and convert it with `from_utc_timestamp(..., 'America/Los_Angeles')` before grouping.
# MAGIC - Visits stay monthly (`fact_park_month`): there is no daily visit count to divide by, so compare a day measure
# MAGIC   with visits only after summing it to the month.
