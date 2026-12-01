# Databricks notebook source
# MAGIC %md
# MAGIC # 09 Star schema: Gold -> two dimensions and four facts for the dashboard
# MAGIC
# MAGIC Builds the star schema in `workspace.nps_tourism` from four Gold tables. It has the tables, grains, key
# MAGIC columns and measures of the Snowflake scripts `snowflake/02_load_star.sql`, `04_load_reservations.sql` and
# MAGIC `06_load_news.sql`. `park_key` is derived differently: the rank of `park_code` here, an `IDENTITY` in
# MAGIC Snowflake. `docs/star_schema.md` describes the model and lists the differences in load, keys, types, comments,
# MAGIC constraints and checks.
# MAGIC
# MAGIC | Table | Grain | Built from |
# MAGIC | --- | --- | --- |
# MAGIC | `dim_park` | one row per national park | `gold_park_month` |
# MAGIC | `dim_month` | one row per calendar month | `gold_park_month` |
# MAGIC | `fact_park_month` | one row per park x month | `gold_park_month` |
# MAGIC | `fact_park_month_reservations` | one row per park x month | `gold_park_month_reservations` |
# MAGIC | `fact_month_gkg` | one row per calendar month | `gold_month_gkg` |
# MAGIC | `fact_park_month_news` | one row per park x month | `gold_park_month_news` |
# MAGIC
# MAGIC The notebook runs in three steps:
# MAGIC 1. **Build**: each star table is first built as a temporary view, `stage_<table>`.
# MAGIC 2. **Check**: the gates compare the views with the Gold tables. A failed gate stops the run before any table
# MAGIC    is touched, so the tables of the previous run stay as they were, with their constraints.
# MAGIC 3. **Publish**: after every gate has passed, the six tables are replaced from the views, checked against them,
# MAGIC    and given their column comments and constraints.
# MAGIC
# MAGIC A view is computed again from Gold each time it is read, so the Gold tables must not change while this notebook
# MAGIC runs: run it after `03_gold`, `05_reservations` and `07_gdelt_news` have finished. Always use **Run all**: every
# MAGIC cell relies on the first one. Safe to rerun: every table is replaced, and `park_key` is computed from
# MAGIC `park_code` alone, so a rerun gives every park the same key. The notebook prints gates and totals only, never
# MAGIC the park x month values.

# COMMAND ----------

spark.sql("USE workspace.nps_tourism")

# tests/run_notebook_local.py defines LOCAL = True before it runs this cell. Local Spark has no Unity Catalog, so the
# statements that only Unity Catalog can run (dropping and declaring PRIMARY KEY and FOREIGN KEY constraints, column
# comments, NOT NULL, the information_schema read-back) are skipped there.
UNITY_CATALOG = not globals().get("LOCAL", False)

DIMENSIONS = ["dim_park", "dim_month"]
FACTS = ["fact_park_month", "fact_park_month_reservations", "fact_month_gkg", "fact_park_month_news"]


def stage(table: str) -> str:
    """The temporary view that holds a star table until every gate has passed."""
    return f"stage_{table}"


# The columns of each Gold table, in order. The star holds every one of them: a gate below checks that each Gold
# table still has exactly these columns, and that the star joined back gives the Gold rows unchanged.
GOLD_COLUMNS = {
    "gold_park_month": [
        "park_code", "park_name", "states", "year", "month", "month_key", "month_seq", "month_start",
        "visitors", "visitors_last_year", "yoy_change_pct", "visitors_12m", "share_of_year", "search_index",
        "tavg_f", "tmax_f", "tmin_f", "prcp_in", "snow_in", "used_backup_station",
        "holiday_count", "three_day_weekend_count", "weekend_days", "days_in_month"],
    "gold_park_month_reservations": [
        "park_code", "month_key", "month_start", "otb_complete",
        "camping_otb", "camping_stays", "camping_paid0_stays", "all_otb", "all_stays"],
    "gold_month_gkg": ["month_key", "month_start", "files_listed", "files_ok", "slots", "coverage", "records"],
    "gold_park_month_news": [
        "park_code", "month_key", "month_start",
        "news_all", "news_url", "news_all_per_million", "news_url_per_million"],
}

# The keys. Unity Catalog stores PRIMARY KEY and FOREIGN KEY constraints but does not enforce them: they document the
# model for the dashboard and for anyone who reads the catalog. The gates of this notebook test them with queries.
PRIMARY_KEYS = {
    "dim_park": ["park_key"],
    "dim_month": ["month_key"],
    "fact_park_month": ["park_key", "month_key"],
    "fact_park_month_reservations": ["park_key", "month_key"],
    "fact_month_gkg": ["month_key"],
    "fact_park_month_news": ["park_key", "month_key"],
}
FOREIGN_KEYS = [  # (table, column, parent table): the column is the primary key of the parent
    ("fact_park_month", "park_key", "dim_park"),
    ("fact_park_month", "month_key", "dim_month"),
    ("fact_park_month_reservations", "park_key", "dim_park"),
    ("fact_park_month_reservations", "month_key", "dim_month"),
    ("fact_month_gkg", "month_key", "dim_month"),
    ("fact_park_month_news", "park_key", "dim_park"),
    ("fact_park_month_news", "month_key", "dim_month"),
]
# The columns that the Snowflake scripts declare NOT NULL. Unity Catalog enforces NOT NULL on Delta tables; a gate
# below counts the NULLs in these columns first, so a NULL stops the run with a clear message.
NOT_NULL = {
    "dim_park": ["park_key", "park_code", "park_name", "states"],
    "dim_month": ["month_key", "year", "month", "month_name", "quarter", "month_seq", "month_start",
                  "days_in_month", "weekend_days", "holiday_count", "three_day_weekend_count"],
    "fact_park_month": ["park_key", "month_key"],
    "fact_park_month_reservations": ["park_key", "month_key", "otb_complete"],
    "fact_month_gkg": ["month_key", "files_listed", "files_ok", "slots", "coverage", "records"],
    "fact_park_month_news": ["park_key", "month_key"],
}

# One comment per column, in the order of the table's columns (a gate checks both). Additive = sums over parks and
# months; semi-additive = sums over one of them only; non-additive = do not sum.
COLUMN_COMMENTS = {
    "dim_park": {
        "park_key": "Surrogate key: rank of park_code in alphabetical order",
        "park_code": "Natural key: NPS unit code",
        "park_name": "Park name",
        "states": "States the park lies in, alphabetical",
    },
    "dim_month": {
        "month_key": "Key: YYYYMM, 202507 = July 2025",
        "year": "Calendar year",
        "month": "Month number, 1-12",
        "month_name": "Jan ... Dec",
        "quarter": "Calendar quarter, 1-4",
        "month_seq": "year x 12 + month - 1: consecutive months differ by 1",
        "month_start": "First day of the month",
        "days_in_month": "Days in the month",
        "weekend_days": "Saturdays and Sundays in the month",
        "holiday_count": "Observed federal holidays in the month",
        "three_day_weekend_count": "Holidays on a Monday or a Friday",
    },
    "fact_park_month": {
        "park_key": "dim_park",
        "month_key": "dim_month",
        "visitors": "Additive: recreation visitors",
        "visitors_last_year": "Additive: visitors in the same month one year earlier",
        "yoy_change_pct": "Non-additive: percent change against visitors_last_year",
        "visitors_12m": "Semi-additive (parks, not months): this month plus the 11 before it",
        "share_of_year": "Non-additive: this month / the calendar-year total of the park",
        "search_index": "Non-additive: Google Trends 0-100, scaled within each park",
        "tavg_f": "Non-additive: mean temperature, F",
        "tmax_f": "Non-additive: mean daily maximum temperature, F",
        "tmin_f": "Non-additive: mean daily minimum temperature, F",
        "prcp_in": "Semi-additive (months, not parks): monthly precipitation total, inches",
        "snow_in": "Semi-additive (months, not parks): monthly snowfall total, inches",
        "used_backup_station": "0/1 flag, 1 = tavg_f, tmax_f and tmin_f come from the backup station of the park",
    },
    "fact_park_month_reservations": {
        "park_key": "dim_park",
        "month_key": "dim_month",
        "otb_complete": "0/1 flag, 1 = camping_otb holds every booking made before day 1",
        "camping_otb": "Additive: camping stays starting in the month, booked before day 1",
        "camping_stays": "Additive: all camping stays starting in the month",
        "camping_paid0_stays": "Additive: camping stays with total_paid = 0 (closures show up here)",
        "all_otb": "Additive: camping_otb over every reservation family",
        "all_stays": "Additive: camping_stays over every reservation family",
    },
    "fact_month_gkg": {
        "month_key": "dim_month",
        "files_listed": "Additive (months): 15-minute GKG files in the GDELT master list",
        "files_ok": "Additive (months): files downloaded, MD5-checked and scanned",
        "slots": "Additive (months): 96 x the days of the month, one file every 15 minutes",
        "coverage": "Non-additive: files_ok / slots",
        "records": "Additive (months): well-formed GKG records in the ok files",
    },
    "fact_park_month_news": {
        "park_key": "dim_park",
        "month_key": "dim_month",
        "news_all": "Additive: match rows (record, URL, park)",
        "news_url": "Additive: the match rows that pass URL rule R0",
        "news_all_per_million": "Semi-additive (parks, not months): 1e6 x news_all / records of the month",
        "news_url_per_million": "Semi-additive (parks, not months): 1e6 x news_url / records of the month",
    },
}
for table, comments in COLUMN_COMMENTS.items():  # each comment goes into a SQL literal at the end
    for column, comment in comments.items():
        assert "'" not in comment and "\\" not in comment, f"{table}.{column}: no quote or backslash in a comment"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build: the star as temporary views
# MAGIC
# MAGIC Each view `stage_<table>` holds what the table will hold. Nothing is written yet.
# MAGIC
# MAGIC Dimensions:
# MAGIC - `dim_park`: `park_name` and `states` depend only on `park_code`, so `SELECT DISTINCT` gives one row per park.
# MAGIC   `park_key` = the rank of `park_code` in alphabetical order (GRCA 1, GRSM 2, YELL 3, YOSE 4, ZION 5 for the five
# MAGIC   parks). It depends on the set of park codes only, never on the order in which rows arrive, so a rerun gives
# MAGIC   the same keys. A new park whose code sorts before an existing one would shift the keys after it; every fact is
# MAGIC   rebuilt in the same run from this `dim_park`, so the facts always agree with it.
# MAGIC - `dim_month`: the calendar columns depend only on `month_key`, so `SELECT DISTINCT` gives one row per month.
# MAGIC   `month_name` and `quarter` are derived from `month_start`, as in `02_load_star.sql`.
# MAGIC
# MAGIC Both are Type 1: they hold the current values of `gold_park_month`. If a park had two names in Gold, `dim_park`
# MAGIC would get two rows for one `park_code`, and the gates stop the run.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW stage_dim_park AS
# MAGIC SELECT ROW_NUMBER() OVER (ORDER BY park_code) AS park_key, park_code, park_name, states
# MAGIC FROM (SELECT DISTINCT park_code, park_name, states FROM gold_park_month) AS p;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW stage_dim_month AS
# MAGIC SELECT DISTINCT
# MAGIC   month_key,
# MAGIC   year,
# MAGIC   month,
# MAGIC   DATE_FORMAT(month_start, 'MMM') AS month_name,
# MAGIC   QUARTER(month_start)            AS quarter,
# MAGIC   month_seq,
# MAGIC   month_start,
# MAGIC   days_in_month,
# MAGIC   weekend_days,
# MAGIC   holiday_count,
# MAGIC   three_day_weekend_count
# MAGIC FROM gold_park_month;

# COMMAND ----------

# MAGIC %md
# MAGIC Facts: each copies the measures of one Gold table and replaces `park_code` with `park_key` from `dim_park`.
# MAGIC - `fact_park_month`, `fact_park_month_reservations` and `fact_park_month_news` have the grain and keys of
# MAGIC   `gold_park_month`, one row per park x month, so they join 1:1 through `dim_park` and `dim_month`.
# MAGIC - `fact_month_gkg` has one row per month and no park: it is the denominator of the news shares.
# MAGIC - `fact_month_gkg` and `fact_park_month_news` take `month_key` from `dim_month`, as in `06_load_news.sql`.
# MAGIC
# MAGIC The joins to the dimensions are LEFT JOINs: a park or month missing from a dimension gives a NULL key, which the
# MAGIC gates count, instead of silently dropping the row.
# MAGIC
# MAGIC `visitors_last_year`, `yoy_change_pct`, `visitors_12m` and `share_of_year` are computed from `visitors` in
# MAGIC `03_gold` and stored here unchanged; the per-million news columns come from `07_gdelt_news` the same way.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW stage_fact_park_month AS
# MAGIC SELECT
# MAGIC   p.park_key,
# MAGIC   g.month_key,
# MAGIC   g.visitors,
# MAGIC   g.visitors_last_year,
# MAGIC   g.yoy_change_pct,
# MAGIC   g.visitors_12m,
# MAGIC   g.share_of_year,
# MAGIC   g.search_index,
# MAGIC   g.tavg_f,
# MAGIC   g.tmax_f,
# MAGIC   g.tmin_f,
# MAGIC   g.prcp_in,
# MAGIC   g.snow_in,
# MAGIC   g.used_backup_station
# MAGIC FROM gold_park_month AS g
# MAGIC LEFT JOIN stage_dim_park AS p
# MAGIC   ON p.park_code = g.park_code;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW stage_fact_park_month_reservations AS
# MAGIC SELECT
# MAGIC   p.park_key,
# MAGIC   g.month_key,
# MAGIC   g.otb_complete,
# MAGIC   g.camping_otb,
# MAGIC   g.camping_stays,
# MAGIC   g.camping_paid0_stays,
# MAGIC   g.all_otb,
# MAGIC   g.all_stays
# MAGIC FROM gold_park_month_reservations AS g
# MAGIC LEFT JOIN stage_dim_park AS p
# MAGIC   ON p.park_code = g.park_code;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW stage_fact_month_gkg AS
# MAGIC SELECT
# MAGIC   m.month_key,
# MAGIC   g.files_listed,
# MAGIC   g.files_ok,
# MAGIC   g.slots,
# MAGIC   g.coverage,
# MAGIC   g.records
# MAGIC FROM gold_month_gkg AS g
# MAGIC LEFT JOIN stage_dim_month AS m
# MAGIC   ON m.month_key = g.month_key;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW stage_fact_park_month_news AS
# MAGIC SELECT
# MAGIC   p.park_key,
# MAGIC   m.month_key,
# MAGIC   g.news_all,
# MAGIC   g.news_url,
# MAGIC   g.news_all_per_million,
# MAGIC   g.news_url_per_million
# MAGIC FROM gold_park_month_news AS g
# MAGIC LEFT JOIN stage_dim_park AS p
# MAGIC   ON p.park_code = g.park_code
# MAGIC LEFT JOIN stage_dim_month AS m
# MAGIC   ON m.month_key = g.month_key;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check: the gates
# MAGIC
# MAGIC Every gate compares the views with the Gold tables read in this run, and stops the run if it fails; no table
# MAGIC has been touched yet. Gates and totals only: no park x month value is shown. The messages name the star tables
# MAGIC (`dim_park`, ...), not their `stage_` views; gate 6 names the Gold table that its fact is compared with.
# MAGIC 1. Columns: each Gold table has the columns of `GOLD_COLUMNS`, and each star table has one comment per column.
# MAGIC 2. Row counts: one row per park and per month in the dimensions, every park in every month in
# MAGIC    `fact_park_month`, and each fact has the rows of its Gold table.
# MAGIC 3. Keys: every primary key is unique and never NULL, `park_code` is unique in `dim_park`, the `NOT_NULL`
# MAGIC    columns hold no NULL, `park_key` follows `park_code`, and `month_name` and `quarter` follow `month`.
# MAGIC 4. No orphan keys: every foreign key value is in its dimension.
# MAGIC 5. 1:1: the two other park x month facts have exactly the keys of `fact_park_month`, and `fact_month_gkg` has
# MAGIC    exactly the months of `dim_month`.
# MAGIC 6. Values: each fact, joined back to its dimensions in the layout of its Gold table, gives the Gold rows
# MAGIC    unchanged: `EXCEPT ALL` over whole rows returns 0 rows both ways, NULLs included. If it does not, the gate
# MAGIC    compares the key and one column at a time and names every column that differs.
# MAGIC 7. Totals: the sums of the counts in each fact equal the same sums in its Gold table.

# COMMAND ----------

# Gate 1: the columns
for gold, columns in GOLD_COLUMNS.items():
    got = spark.table(gold).columns
    assert got == columns, f"{gold}: columns {got}, expected {columns}. Update GOLD_COLUMNS and the star together"
for table, comments in COLUMN_COMMENTS.items():
    got = spark.table(stage(table)).columns
    assert got == list(comments), f"{table}: columns {got}, comments for {list(comments)}"
print(f"Columns: the 4 Gold tables have the expected {sum(len(c) for c in GOLD_COLUMNS.values())} columns; "
      f"the 6 star tables have one comment for each of their {sum(len(c) for c in COLUMN_COMMENTS.values())} columns")

# Gate 2: row counts against the Gold tables of this run
rows = {t: spark.table(stage(t)).count() for t in DIMENSIONS + FACTS}
parks, months, gold_rows = spark.sql(
    "SELECT COUNT(DISTINCT park_code), COUNT(DISTINCT month_key), COUNT(*) FROM gold_park_month").first()
gold_res = spark.table("gold_park_month_reservations").count()
gold_gkg = spark.table("gold_month_gkg").count()
gold_news = spark.table("gold_park_month_news").count()
assert rows["dim_park"] == parks, f"dim_park: {rows['dim_park']} rows, gold_park_month has {parks} parks"
assert rows["dim_month"] == months, f"dim_month: {rows['dim_month']} rows, gold_park_month has {months} months"
assert rows["fact_park_month"] == gold_rows == parks * months, (
    f"fact_park_month {rows['fact_park_month']} rows, gold_park_month {gold_rows}, parks x months {parks * months}")
assert rows["fact_park_month_reservations"] == gold_res == rows["fact_park_month"], (
    f"fact_park_month_reservations {rows['fact_park_month_reservations']} rows, gold_park_month_reservations "
    f"{gold_res}, fact_park_month {rows['fact_park_month']}")
assert rows["fact_month_gkg"] == gold_gkg == rows["dim_month"], (
    f"fact_month_gkg {rows['fact_month_gkg']} rows, gold_month_gkg {gold_gkg}, dim_month {rows['dim_month']}")
assert rows["fact_park_month_news"] == gold_news == rows["fact_park_month"], (
    f"fact_park_month_news {rows['fact_park_month_news']} rows, gold_park_month_news {gold_news}, "
    f"fact_park_month {rows['fact_park_month']}")
print("Row counts (2015-01..2025-12 gives 5, 132, 660, 660, 132, 660):")
for table, n in rows.items():
    print(f"  {table:<30} {n:>4}")
print(f"  = {parks} parks, {months} months, {parks} x {months} park-months; each fact = the rows of its Gold table")

# COMMAND ----------

# Gate 3: unique keys, no NULL in a key or in a NOT NULL column, and the derived columns of the dimensions
for table, key in PRIMARY_KEYS.items():
    n, distinct, null_keys = spark.sql(f"""
        SELECT COUNT(*), COUNT(DISTINCT {', '.join(key)}), COUNT_IF({' OR '.join(f'{c} IS NULL' for c in key)})
        FROM {stage(table)}""").first()
    assert null_keys == 0 and n == distinct, f"{table}: {n} rows, {distinct} distinct keys {key}, {null_keys} NULL"
codes, distinct_codes = spark.sql(
    f"SELECT COUNT(park_code), COUNT(DISTINCT park_code) FROM {stage('dim_park')}").first()
assert codes == distinct_codes == rows["dim_park"], (
    f"dim_park: {rows['dim_park']} rows, {codes} park codes, {distinct_codes} distinct: a park has two names or states")
for table, columns in NOT_NULL.items():
    nulls = spark.sql(
        f"SELECT {', '.join(f'COUNT_IF({c} IS NULL) AS {c}' for c in columns)} FROM {stage(table)}").first()
    nulls = {c: n for c, n in nulls.asDict().items() if n}
    assert not nulls, f"{table}: NULLs in NOT NULL columns {nulls}"
keys = sorted((r.park_key, r.park_code) for r in spark.table(stage("dim_park")).collect())
assert [k for k, _ in keys] == list(range(1, len(keys) + 1)), f"park_key is not 1..{len(keys)}: {keys}"
assert [c for _, c in keys] == sorted(c for _, c in keys), f"park_key does not follow park_code: {keys}"
# month_name and quarter are the only columns of dim_month that Gold does not have, so gate 6 cannot check them
bad_months = spark.sql(f"""
    SELECT COUNT_IF(month_name <> ELEMENT_AT(ARRAY('Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun',
                                                   'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'), month)
                    OR quarter <> (month + 2) DIV 3)
    FROM {stage('dim_month')}""").first()[0]
assert bad_months == 0, f"dim_month: {bad_months} months whose month_name or quarter does not follow month"
print("Keys: every primary key unique and never NULL, park_code unique in dim_park, "
      f"0 NULLs in the {sum(len(c) for c in NOT_NULL.values())} NOT NULL columns")
print("park_key:", ", ".join(f"{code} {key}" for key, code in keys))
print("dim_month: month_name (Jan ... Dec) and quarter follow month in every month")

# Gate 4: no orphan keys. LEFT ANTI JOIN keeps the fact rows without a dimension row, a NULL key included.
for table, column, parent in FOREIGN_KEYS:
    orphans = spark.sql(f"""
        SELECT COUNT(*) FROM {stage(table)} AS f
        LEFT ANTI JOIN {stage(parent)} AS d ON d.{column} = f.{column}""").first()[0]
    assert orphans == 0, f"{table}.{column}: {orphans} rows without a row in {parent}"
print(f"Orphans: 0 in each of the {len(FOREIGN_KEYS)} foreign keys")

# Gate 5: 1:1. With the unique keys of gate 3, no key on one side only means each row has exactly one partner.
ONE_TO_ONE = [  # (table, the table whose keys it must have, key)
    ("fact_park_month_reservations", "fact_park_month", ["park_key", "month_key"]),
    ("fact_park_month_news", "fact_park_month", ["park_key", "month_key"]),
    ("fact_month_gkg", "dim_month", ["month_key"]),
]
for table, base, key in ONE_TO_ONE:
    only_base, only_table = spark.sql(f"""
        SELECT COUNT_IF(t.{key[0]} IS NULL), COUNT_IF(b.{key[0]} IS NULL)
        FROM {stage(base)} AS b
        FULL OUTER JOIN {stage(table)} AS t ON {' AND '.join(f't.{c} = b.{c}' for c in key)}""").first()
    assert only_base == only_table == 0, (
        f"{table} vs {base} on {key}: {only_base} keys only in {base}, {only_table} only in {table}")
    print(f"1:1: {table} has exactly the keys {key} of {base}")

# COMMAND ----------

# Gate 6: each fact joined back to its dimensions, in the column order of its Gold table, gives the Gold rows.
# EXCEPT ALL compares whole rows, counts duplicates, and treats two NULLs as equal. 0 rows both ways = the same rows.
ROUND_TRIPS = {
    "gold_park_month": """
        SELECT p.park_code, p.park_name, p.states, m.year, m.month, f.month_key, m.month_seq, m.month_start,
               f.visitors, f.visitors_last_year, f.yoy_change_pct, f.visitors_12m, f.share_of_year, f.search_index,
               f.tavg_f, f.tmax_f, f.tmin_f, f.prcp_in, f.snow_in, f.used_backup_station,
               m.holiday_count, m.three_day_weekend_count, m.weekend_days, m.days_in_month
        FROM stage_fact_park_month AS f
        JOIN stage_dim_park AS p ON p.park_key = f.park_key
        JOIN stage_dim_month AS m ON m.month_key = f.month_key""",
    "gold_park_month_reservations": """
        SELECT p.park_code, f.month_key, m.month_start, f.otb_complete,
               f.camping_otb, f.camping_stays, f.camping_paid0_stays, f.all_otb, f.all_stays
        FROM stage_fact_park_month_reservations AS f
        JOIN stage_dim_park AS p ON p.park_key = f.park_key
        JOIN stage_dim_month AS m ON m.month_key = f.month_key""",
    "gold_month_gkg": """
        SELECT f.month_key, m.month_start, f.files_listed, f.files_ok, f.slots, f.coverage, f.records
        FROM stage_fact_month_gkg AS f
        JOIN stage_dim_month AS m ON m.month_key = f.month_key""",
    "gold_park_month_news": """
        SELECT p.park_code, f.month_key, m.month_start,
               f.news_all, f.news_url, f.news_all_per_million, f.news_url_per_million
        FROM stage_fact_park_month_news AS f
        JOIN stage_dim_park AS p ON p.park_key = f.park_key
        JOIN stage_dim_month AS m ON m.month_key = f.month_key""",
}
GOLD_KEYS = {"gold_park_month": ["park_code", "month_key"], "gold_park_month_reservations": ["park_code", "month_key"],
             "gold_month_gkg": ["month_key"], "gold_park_month_news": ["park_code", "month_key"]}


def rows_on_one_side(columns: list[str], table: str, query: str) -> tuple[int, int]:
    """(rows only in the table, rows only in the query's result) over the given columns, with EXCEPT ALL both ways."""
    table_rows = f"SELECT {', '.join(columns)} FROM {table}"
    query_rows = f"SELECT {', '.join(columns)} FROM ({query}) AS q"
    only_table = spark.sql(f"SELECT COUNT(*) FROM ({table_rows} EXCEPT ALL {query_rows}) AS d").first()[0]
    only_query = spark.sql(f"SELECT COUNT(*) FROM ({query_rows} EXCEPT ALL {table_rows}) AS d").first()[0]
    return only_table, only_query


for gold, star in ROUND_TRIPS.items():
    columns = GOLD_COLUMNS[gold]
    assert spark.sql(star).columns == columns, f"{gold}: the round trip gives {spark.sql(star).columns}"
    only_gold, only_star = rows_on_one_side(columns, gold, star)
    differ = []
    if only_gold or only_star:  # name the columns that differ: the key and one column at a time, compared the same way
        key = GOLD_KEYS[gold]
        differ = [c for c in columns if c not in key and rows_on_one_side(key + [c], gold, star) != (0, 0)]
    assert only_gold == only_star == 0, (
        f"{gold}: {only_gold} rows only in Gold, {only_star} only in the star; columns that differ: {differ}")
    print(f"Values: the star gives the {len(columns)} columns of {gold} unchanged (EXCEPT ALL both ways: 0 rows)")

# COMMAND ----------

# Gate 7: totals of the star, each equal to the same total of its Gold table in this run
TOTALS = [  # (fact, Gold table, measures)
    ("fact_park_month", "gold_park_month", ["visitors", "visitors_last_year"]),
    ("fact_park_month_reservations", "gold_park_month_reservations",
     ["camping_otb", "camping_stays", "camping_paid0_stays", "all_otb", "all_stays", "otb_complete"]),
    ("fact_month_gkg", "gold_month_gkg", ["files_listed", "files_ok", "slots", "records"]),
    ("fact_park_month_news", "gold_park_month_news", ["news_all", "news_url"]),
]
for fact, gold, measures in TOTALS:
    sums = ", ".join(f"SUM({c})" for c in measures)
    star_totals = spark.sql(f"SELECT {sums} FROM {stage(fact)}").first()
    gold_totals = spark.sql(f"SELECT {sums} FROM {gold}").first()
    assert tuple(star_totals) == tuple(gold_totals), f"{fact}: totals {tuple(star_totals)}, {gold} {tuple(gold_totals)}"
    # SUM over a column that is NULL in every row is NULL
    print(f"{fact} totals = {gold}: "
          + ", ".join(f"{c} {v:,}" if v is not None else f"{c} NULL" for c, v in zip(measures, star_totals)))

null_res, null_news = spark.sql(f"""
    SELECT (SELECT COUNT_IF(camping_otb IS NULL) FROM {stage('fact_park_month_reservations')}),
           (SELECT COUNT_IF(news_all IS NULL) FROM {stage('fact_park_month_news')})""").first()
print(f"NULL rows: fact_park_month_reservations {null_res} (months after the newest fiscal-year file), "
      f"fact_park_month_news {null_news} (months without an ok GKG file)")
print("For information, the Gold tables of 2015-01..2025-12: otb_complete 523, 15 NULL reservation rows (2025-10..12), "
      "5 NULL news rows (2015-01), news_all 612,919, news_url 174,604, records 703,098,249")
print("Every gate passed: the tables are published below")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Publish: replace the tables
# MAGIC
# MAGIC Reached only when every gate has passed.
# MAGIC 1. Drop the primary key of each existing table with `CASCADE`, which also drops the foreign keys that
# MAGIC    reference it. `CREATE OR REPLACE` then never meets a primary or foreign key of the previous run. The NOT NULL
# MAGIC    columns and column comments of the previous run go away with the replaced table and are declared again below.
# MAGIC    On the first run the tables do not exist yet.
# MAGIC 2. Replace each table from its view, with its table comment.
# MAGIC 3. Check that each table holds exactly the rows of its view: `EXCEPT ALL` both ways returns 0 rows.
# MAGIC
# MAGIC Unlike a failed gate, a failure in this part can leave the tables without their primary and foreign keys, and
# MAGIC some or all of them already replaced. Fix the cause and run again: a passing run rebuilds everything.

# COMMAND ----------

if UNITY_CATALOG:
    existing = [t for t in DIMENSIONS + FACTS if spark.catalog.tableExists(t)]
    for table in existing:  # dimensions first: their CASCADE drops every foreign key of the facts
        spark.sql(f"ALTER TABLE {table} DROP PRIMARY KEY IF EXISTS CASCADE")
    print(f"DROP PRIMARY KEY IF EXISTS CASCADE run on the {len(existing)} existing tables {existing}")
else:
    print("LOCAL: no Unity Catalog, no constraint to drop")

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE dim_park
# MAGIC COMMENT 'Grain: one row per national park. park_key = rank of park_code in alphabetical order. Type 1: the current values of gold_park_month'
# MAGIC AS SELECT * FROM stage_dim_park;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE dim_month
# MAGIC COMMENT 'Grain: one row per calendar month. month_key = YYYYMM. Type 1: the current values of gold_park_month'
# MAGIC AS SELECT * FROM stage_dim_month;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE fact_park_month
# MAGIC COMMENT 'Grain: one row per park x month. Visits, search interest and weather from gold_park_month; additivity in the column comments'
# MAGIC AS SELECT * FROM stage_fact_park_month;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE fact_park_month_reservations
# MAGIC COMMENT 'Grain: one row per park x month. Reservations by stay-start month; on the books = ordered before 00:00 UTC on day 1. Counts are gross. NULL counts from 2025-10 (FY2026 file not published)'
# MAGIC AS SELECT * FROM stage_fact_park_month_reservations;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE fact_month_gkg
# MAGIC COMMENT 'Grain: one row per calendar month (UTC month of the GDELT file). GKG files listed and ok, slots = 96 x days of the month, coverage = files_ok / slots, records = well-formed records in the ok files: the denominator of the news shares. No park: never sum over parks'
# MAGIC AS SELECT * FROM stage_fact_month_gkg;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE fact_park_month_news
# MAGIC COMMENT 'Grain: one row per park x month (UTC month of the GDELT file). news_all = match rows (record, URL, park), news_url = those that pass URL rule R0; per million = 1e6 x count / records of fact_month_gkg in the month. NULL in 2015-01 (no ok GKG file)'
# MAGIC AS SELECT * FROM stage_fact_park_month_news;

# COMMAND ----------

# Each published table holds exactly the rows of its view
for table in DIMENSIONS + FACTS:
    columns = spark.table(stage(table)).columns
    assert spark.table(table).columns == columns, f"{table}: columns {spark.table(table).columns}, view {columns}"
    only_view, only_table = rows_on_one_side(columns, stage(table), f"SELECT * FROM {table}")
    assert only_view == only_table == 0, f"{table}: {only_view} rows only in the view, {only_table} only in the table"
print(f"Published: the {len(DIMENSIONS + FACTS)} tables hold exactly the rows of their views "
      "(EXCEPT ALL both ways: 0 rows)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Constraints and column comments (Unity Catalog)
# MAGIC
# MAGIC Declared on the published tables:
# MAGIC - a comment on every column, with the additivity of each measure;
# MAGIC - NOT NULL on the `NOT_NULL` columns (enforced: Delta rejects a later write with a NULL there);
# MAGIC - a PRIMARY KEY on each table and a FOREIGN KEY from each fact key to its dimension. Unity Catalog stores them
# MAGIC   but does not enforce them: they are informational, and gates 3 and 4 above are the tests.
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
    for table, column, parent in FOREIGN_KEYS:
        spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT fk_{table}_{column} "
                  f"FOREIGN KEY ({column}) REFERENCES {parent} ({column})")
    print(f"Declared: {sum(len(c) for c in COLUMN_COMMENTS.values())} column comments, "
          f"{sum(len(c) for c in NOT_NULL.values())} NOT NULL columns, {len(PRIMARY_KEYS)} primary keys, "
          f"{len(FOREIGN_KEYS)} foreign keys")
else:
    print("LOCAL: no Unity Catalog; column comments, NOT NULL, primary and foreign keys not declared")

# COMMAND ----------

# Read back from information_schema: the comments, the NOT NULL columns and the constraints are all in the catalog
if UNITY_CATALOG:
    tables = ", ".join(f"'{t}'" for t in DIMENSIONS + FACTS)
    catalog_columns = {(r.table_name, r.column_name): (r.comment, r.is_nullable) for r in spark.sql(f"""
        SELECT table_name, column_name, comment, is_nullable FROM workspace.information_schema.columns
        WHERE table_schema = 'nps_tourism' AND table_name IN ({tables})""").collect()}
    expected = {(t, c): (comment, "NO" if c in NOT_NULL[t] else "YES")
                for t, comments in COLUMN_COMMENTS.items() for c, comment in comments.items()}
    differ = sorted(k for k in catalog_columns.keys() | expected.keys() if catalog_columns.get(k) != expected.get(k))
    assert not differ, f"information_schema.columns differs from COLUMN_COMMENTS / NOT_NULL in {differ}"
    constraints = spark.sql(f"""
        SELECT constraint_type, enforced, COUNT(*) AS n FROM workspace.information_schema.table_constraints
        WHERE table_schema = 'nps_tourism' AND table_name IN ({tables})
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
# MAGIC ## The star for the dashboard
# MAGIC
# MAGIC | Table | Grain | Keys |
# MAGIC | --- | --- | --- |
# MAGIC | `dim_park` | one row per national park | `park_key` (surrogate), `park_code` (natural, unique) |
# MAGIC | `dim_month` | one row per calendar month | `month_key` (YYYYMM) |
# MAGIC | `fact_park_month` | one row per park x month | `park_key`, `month_key` |
# MAGIC | `fact_park_month_reservations` | one row per park x month | `park_key`, `month_key` |
# MAGIC | `fact_month_gkg` | one row per calendar month | `month_key` |
# MAGIC | `fact_park_month_news` | one row per park x month | `park_key`, `month_key` |
# MAGIC
# MAGIC How a dashboard should aggregate the measures that cannot simply be summed:
# MAGIC - Additive, `SUM` over parks and months: `visitors`, `visitors_last_year`, the five reservation counts,
# MAGIC   `news_all`, `news_url`; and, over months only, `files_listed`, `files_ok`, `slots`, `records`.
# MAGIC - `visitors_12m` (semi-additive: parks, not months): sum over parks within one month; for a period, take the
# MAGIC   value of its last month, never the sum of its months.
# MAGIC - `prcp_in`, `snow_in` (semi-additive: months, not parks): sum over the months of one park; over parks, use `AVG`.
# MAGIC - `yoy_change_pct`: recompute from the sums, `100 * (SUM(visitors) - SUM(visitors_last_year)) /
# MAGIC   SUM(visitors_last_year)`, over rows where both are not NULL; never average or sum the stored percentages.
# MAGIC - `share_of_year`: show it per park and month; for other groupings recompute it from `visitors`.
# MAGIC - `search_index`: scaled within each park, so compare months of one park (`AVG` over months is fine); never sum
# MAGIC   it or compare it across parks.
# MAGIC - `tavg_f`, `tmax_f`, `tmin_f`: `AVG`, `MIN` or `MAX`, never `SUM`. `used_backup_station`: `SUM` counts the months
# MAGIC   whose temperatures come from the backup station.
# MAGIC - `otb_complete`: filter `otb_complete = 1` before comparing `camping_otb` across months. The counts are NULL in
# MAGIC   2025-10..2025-12; `SUM` skips them, so a total over those months is not a full count.
# MAGIC - `coverage`: for several months, `SUM(files_ok) / SUM(slots)`.
# MAGIC - `news_all_per_million`, `news_url_per_million` (semi-additive: parks, not months): sum over parks within one
# MAGIC   month. For several months, `1e6 * SUM(news_url) / SUM(records)`, with `records` summed over the months of
# MAGIC   `fact_month_gkg` once, not once per park.
# MAGIC - Drill-across: `fact_month_gkg` has no park. Aggregate each fact to the common grain first, then join; joining
# MAGIC   `fact_month_gkg` to a park x month fact before summing counts each month's `records` once per park.
