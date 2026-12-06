# Star schema

The star schema is built in Databricks by `databricks/notebooks/09_star_schema.py`, in `workspace.nps_tourism`,
from four Gold tables:
- `gold_park_month` (660 rows, from `03_gold`) gives `dim_park`, `dim_month` and `fact_park_month`;
- `gold_park_month_reservations` (660 rows, from `05_reservations`) gives `fact_park_month_reservations`;
- `gold_month_gkg` (132 rows) and `gold_park_month_news` (660 rows), both from `07_gdelt_news`, give
  `fact_month_gkg` and `fact_park_month_news`.

It ran on Databricks on 2026-12-01 with every gate passing
([`star_runs/09_star_schema.html`](star_runs/09_star_schema.html)). Run it after `03_gold`, `05_reservations` and
`07_gdelt_news`, with Run all. It runs in three steps:
1. Build: each star table is first built as a temporary view, `stage_<table>`.
2. Check: the gates (below) compare the views with the Gold tables. A failed gate stops the run before any table
   is touched, so the tables of the previous run stay as they were, with their constraints.
3. Publish: after every gate has passed, the six tables are replaced from the views, checked against them, and
   given their column comments and constraints. Unlike a failed gate, a failure in this step can leave the
   tables without their primary and foreign keys, and some or all of them already replaced; a passing run
   rebuilds everything.

A view is computed again from Gold each time it is read, so the Gold tables must not change while the notebook
runs.

Every table is replaced on each run, so a rerun gives the same tables.

`databricks/notebooks/10_detail_star.py` adds the detail under these monthly tables: three dimensions and four
facts at the finest grain of each source, and a park x day fact between them (see
[Detail star](#detail-star-10_detail_star)). It ran on Databricks on 2026-12-01 with every gate passing. Run it
after
`09_star_schema`: 10 reads `dim_park`, `dim_month` and three monthly facts of 09, and a rerun of 09 drops the
foreign keys of 10 that reference `dim_park`. The order is always 09, then 10.

The queries (`databricks/queries/`) and the dashboard datasets (`databricks/dashboard/datasets/`) read these
tables. The Job (`databricks/jobs/nps_pipeline.job.yml`) runs 09, then 10, then `11_queries`; it has no schedule.

## History: the Snowflake star schema

The model was first built in Snowflake, in the database `NPS_TOURISM`, schema `DW`, from CSV exports of the same Gold
tables. After the Snowflake trial expired, the star schema moved to Databricks. The scripts stay in
`snowflake/` for reference.
- `01_setup.sql`, `02_load_star.sql`, `03_checks.sql`, `04_load_reservations.sql` and `05_checks_reservations.sql`
  were run in Snowflake in November 2026 and passed. They loaded `DIM_PARK`, `DIM_MONTH`, `FACT_PARK_MONTH` and
  `FACT_PARK_MONTH_RESERVATIONS`; all 11 checks of `05_checks_reservations.sql` passed, and a rerun of the
  reservation MERGE changed 0 rows.
- `06_load_news.sql` and `07_checks_news.sql` (`FACT_MONTH_GKG` and `FACT_PARK_MONTH_NEWS`) were written and
  emulated in DuckDB, but never run in Snowflake.

`09_star_schema` builds the same six tables, with the same columns in the same order, the same grains, key columns
and measures, and the same derivation of `month_name` and `quarter`. What differs:

| | Snowflake (`snowflake/`) | Databricks (`09_star_schema`) |
| --- | --- | --- |
| Source | Gold exported to CSV, uploaded to a stage, copied into `STAGING` | The Gold Delta tables of the same schema, read directly |
| Load | `MERGE` into tables that persist between runs: it inserts new rows and updates changed ones, and never deletes a row that left Gold | `CREATE OR REPLACE TABLE ... AS SELECT` from the checked views on every run: a row that left Gold leaves the star |
| `park_key` | `IDENTITY`, assigned by Snowflake in the order of insertion | The rank of `park_code` in alphabetical order |
| Types | `VARCHAR(4)`, `VARCHAR(100)`, `VARCHAR(20)`, `VARCHAR(3)` for the text columns; `INTEGER` and `BIGINT`, both `NUMBER(38,0)` | `STRING` for the text columns; `INT` (32-bit) and `BIGINT`, the types of the Gold tables |
| Column descriptions | SQL `--` comments in the scripts; table comments only | A catalog comment on every column, with the additivity of each measure, read back from `information_schema`; table comments too |
| Constraints | PRIMARY KEY, UNIQUE and FOREIGN KEY stored, not enforced; NOT NULL enforced. Names such as `fk_fact_park`, `fk_fact_res_month`, `uq_dim_park_code` | PRIMARY KEY and FOREIGN KEY declared in Unity Catalog, not enforced; NOT NULL enforced. Unity Catalog has no UNIQUE constraint: a gate checks that `park_code` is unique. Names `pk_<table>` and `fk_<table>_<column>` |
| Checks | Separate read-only scripts (`03`, `05`, `07`) with PASS/FAIL rows, run after the load | Gates in the notebook, Python asserts that stop the run before the tables are replaced, and a check of the published tables against the views |
| Table names | Upper case (`DW.FACT_PARK_MONTH`) | Lower case (`fact_park_month`) |

## Model

```mermaid
erDiagram
    dim_park ||--o{ fact_park_month : "park_key"
    dim_month ||--o{ fact_park_month : "month_key"
    dim_park ||--o{ fact_park_month_reservations : "park_key"
    dim_month ||--o{ fact_park_month_reservations : "month_key"
    dim_park ||--o{ fact_park_month_news : "park_key"
    dim_month ||--o{ fact_park_month_news : "month_key"
    dim_month ||--|| fact_month_gkg : "month_key"
    dim_park {
        INT park_key PK "surrogate key: rank of park_code"
        STRING park_code "natural key: NPS unit code, unique"
        STRING park_name
        STRING states
    }
    dim_month {
        INT month_key PK "YYYYMM"
        INT year
        INT month
        STRING month_name
        INT quarter
        INT month_seq
        DATE month_start
        INT days_in_month
        INT weekend_days
        BIGINT holiday_count
        BIGINT three_day_weekend_count
    }
    fact_park_month {
        INT park_key PK, FK
        INT month_key PK, FK
        BIGINT visitors "additive"
        BIGINT visitors_last_year "additive"
        DOUBLE yoy_change_pct "non-additive"
        BIGINT visitors_12m "semi-additive: parks, not months"
        DOUBLE share_of_year "non-additive"
        INT search_index "non-additive"
        DOUBLE tavg_f "non-additive"
        DOUBLE tmax_f "non-additive"
        DOUBLE tmin_f "non-additive"
        DOUBLE prcp_in "semi-additive: months, not parks"
        DOUBLE snow_in "semi-additive: months, not parks"
        INT used_backup_station "0/1 flag"
    }
    fact_park_month_reservations {
        INT park_key PK, FK
        INT month_key PK, FK
        INT otb_complete "0/1 flag"
        BIGINT camping_otb "additive"
        BIGINT camping_stays "additive"
        BIGINT camping_paid0_stays "additive"
        BIGINT all_otb "additive"
        BIGINT all_stays "additive"
    }
    fact_park_month_news {
        INT park_key PK, FK
        INT month_key PK, FK
        BIGINT news_all "additive"
        BIGINT news_url "additive"
        DOUBLE news_all_per_million "semi-additive: parks, not months"
        DOUBLE news_url_per_million "semi-additive: parks, not months"
    }
    fact_month_gkg {
        INT month_key PK, FK
        BIGINT files_listed "additive: months"
        BIGINT files_ok "additive: months"
        INT slots "additive: months"
        DOUBLE coverage "non-additive"
        BIGINT records "additive: months"
    }
```

Every table has a `COMMENT 'Grain: ...'`, and every column a comment; the comment of each measure states its
additivity.

- `dim_park`: grain is one row per national park. Type 1: it holds the current values of `gold_park_month`.
  - `park_key` is the surrogate key: the rank of `park_code` in alphabetical order (GRCA 1, GRSM 2, YELL 3, YOSE 4,
    ZION 5). It depends on the set of park codes only, not on the order in which rows arrive, so a rerun gives every
    park the same key. A new park whose code sorts before an existing one would shift the keys after it; every fact
    is rebuilt in the same run from the same `dim_park`, so the facts always agree with it.
  - `park_code` is the natural key. Other columns: `park_name`, `states`.
- `dim_month`: grain is one row per calendar month. Type 1. `month_key` (YYYYMM) is the key.
  - Other columns: `year`, `month`, `month_name` (Jan ... Dec), `quarter`, `month_seq`, `month_start`,
    `days_in_month`, `weekend_days`, `holiday_count`, `three_day_weekend_count`. `month_name` and `quarter` are
    derived from `month_start`; the others are copied from `gold_park_month`.
- `fact_park_month`: grain is one row per park x month. Keys are `park_key` and `month_key`.
  - Additive (sums over parks and months): `visitors`, `visitors_last_year`.
  - Semi-additive: `visitors_12m` sums over parks, not months. `prcp_in` and `snow_in` sum over months, not parks.
  - Non-additive (do not sum): `yoy_change_pct`, `share_of_year`, `search_index`, `tavg_f`, `tmax_f`, `tmin_f`.
  - Flag: `used_backup_station`, 1 = `tavg_f`, `tmax_f` and `tmin_f` come from the park's backup station.
  - `visitors_last_year`, `yoy_change_pct`, `visitors_12m` and `share_of_year` are computed from `visitors` in
    `03_gold` and stored, so the star holds every Gold column.
- All 24 columns of `gold_park_month` are in the star: `fact_park_month` joined to `dim_park` and `dim_month` gives
  them back.

- `fact_park_month_reservations`: grain is one row per park x month, the grain and keys of `fact_park_month`, so the
  two facts join 1:1 through `dim_park` and `dim_month`. Keys are `park_key` and `month_key`.
  - A reservation counts once, in the month its stay starts. On the books (`_otb`) = ordered before 00:00 UTC on
    day 1 of that month. Counts are gross: the source files have no cancellation status.
  - Additive (sums over parks and months): `camping_otb`, `camping_stays`, `camping_paid0_stays`, `all_otb`,
    `all_stays`. Each reservation is in exactly one park and one month.
  - Flag: `otb_complete`, 1 = `camping_otb` holds every booking made before day 1 (523 of 660 rows; YELL from
    2022-03, the other parks from 2015-10, all through 2025-09).
  - The five counts are NULL in 2025-10..2025-12 (15 rows): those stays are in the FY2026 file, not published yet.

- `fact_month_gkg`: grain is one row per calendar month, the 132 months of `dim_month`. The key is `month_key`.
  A month is the UTC month of the GDELT file. The fact has no park: it is the denominator of the news shares.
  - Additive over months: `files_listed` (15-minute GKG files in the GDELT master list), `files_ok` (files
    downloaded, MD5-checked and scanned), `slots` (96 x the days of the month) and `records` (well-formed GKG records
    in the ok files).
  - Non-additive: `coverage` = `files_ok / slots`. For several months, divide `SUM(files_ok)` by `SUM(slots)`.
  - 2015-01 has 0 in every count: the first GKG file of the scan is from 2015-02-18. 12 months have coverage under
    0.95, among them 2025-06 (the outage of 2025-06-15..2025-07-01, 1,311 of 2,880 files).
- `fact_park_month_news`: grain is one row per park x month, the grain and keys of `fact_park_month`, so the two
  facts join 1:1 through `dim_park` and `dim_month`. Keys are `park_key` and `month_key`.
  - Additive (sums over parks and months): `news_all`, the match rows (record, URL, park), and `news_url`, the match
    rows whose URL path holds the park's name (rule R0). Each match row is in exactly one park and one month.
  - Semi-additive (parks, not months): `news_all_per_million` and `news_url_per_million` = 1e6 x the count /
    `records` of `fact_month_gkg` in the same month. In one month all parks share that denominator, so they sum over
    parks. Over several months, sum the counts and divide by the `records` of `fact_month_gkg` summed over the months
    only, once, not once per park.
  - The four news columns are NULL in 2015-01 (5 rows, 20 cells), the month without an ok GKG file. Elsewhere a
    park-month with no match has 0.

## Constraints

After every gate has passed and the tables are published, `09_star_schema` declares in Unity Catalog:
- a PRIMARY KEY on each table: `park_key`, `month_key`, or (`park_key`, `month_key`);
- a FOREIGN KEY from each `park_key` and `month_key` of a fact to its dimension (7 in all);
- NOT NULL on the keys, on every column of the two dimensions and of `fact_month_gkg`, and on `otb_complete`: the
  columns that the Snowflake scripts declare NOT NULL.

Unity Catalog stores the primary and foreign keys but does not enforce them: they document the model for the
dashboard and the catalog. NOT NULL is enforced on Delta tables. The notebook reads the comments, the NOT NULL
columns and the constraints back from `information_schema`. Before it replaces the tables, it drops the primary
keys of the previous run with `CASCADE`, which drops the foreign keys that reference them. The NOT NULL columns
and column comments of the previous run go away with the replaced tables and are declared again.

## Gates

Each gate compares the views `stage_<table>` with the Gold tables read in the same run, and stops the run if it
fails, before any table is replaced. The notebook prints gates and totals only, never the park x month values.
1. Columns: each Gold table has the expected columns, and each star table has one comment per column.
2. Row counts: `dim_park` has one row per park of `gold_park_month`, `dim_month` one row per month,
   `fact_park_month` one row per park and month (parks x months), and each fact has the rows of its Gold table. For
   2015-01..2025-12: 5, 132, 660, 660, 132 and 660.
3. Keys: every primary key is unique and never NULL, `park_code` is unique in `dim_park`, the NOT NULL columns
   hold no NULL, and `park_key` is 1, 2, ... in the order of `park_code`. `month_name` and `quarter`, the only
   columns of `dim_month` that Gold does not have, follow `month` in every month.
4. No orphan keys: every `park_key` and `month_key` of a fact is in its dimension.
5. 1:1: `fact_park_month_reservations` and `fact_park_month_news` have exactly the keys of `fact_park_month`;
   `fact_month_gkg` has exactly the months of `dim_month`.
6. Values: each fact, joined back to `dim_park` and `dim_month` in the column order of its Gold table, gives the
   Gold rows unchanged: `EXCEPT ALL` over whole rows returns 0 rows both ways, NULLs included. On a difference, the
   gate compares the key and one column at a time and names every column that differs.
7. Totals: the sums of the counts in each fact equal the same sums in its Gold table.

After the publish step, each of the six tables must hold exactly the rows of its view (`EXCEPT ALL` both ways
returns 0 rows).

On local PySpark (`tests/run_notebook_local.py --all-columns`) every gate and the publish check pass, with the
committed reservation and news CSVs and a `gold_park_month` stand-in that has the real 660 keys and synthetic
visits, search interest, weather and holiday counts. Six planted faults each stop that run;
[Star schema in Databricks](pipeline.md#star-schema-in-databricks) lists them.

## Aggregating the measures in a dashboard

- `SUM` over parks and months: `visitors`, `visitors_last_year`, the five reservation counts, `news_all`,
  `news_url`. Over months only: `files_listed`, `files_ok`, `slots`, `records`.
- `visitors_12m`: sum over parks within one month. For a period, take the value of its last month, never the sum of
  its months.
- `prcp_in`, `snow_in`: sum over the months of one park. Over parks, use `AVG`.
- `yoy_change_pct`: recompute from the sums, `100 * (SUM(visitors) - SUM(visitors_last_year)) /
  SUM(visitors_last_year)`, over the rows where both are not NULL.
- `share_of_year`: show it per park and month; for any other grouping, recompute it from `visitors`.
- `search_index`: scaled within each park. Compare the months of one park; do not sum it or compare it across parks.
- `tavg_f`, `tmax_f`, `tmin_f`: `AVG`, `MIN` or `MAX`, never `SUM`. `SUM(used_backup_station)` counts the months whose
  temperatures come from the backup station.
- `camping_otb`: filter `otb_complete = 1` before comparing months. The counts are NULL in 2025-10..2025-12, and `SUM`
  skips NULLs, so a total over those months is not a full count.
- `coverage`: for several months, `SUM(files_ok) / SUM(slots)`.
- `news_all_per_million`, `news_url_per_million`: sum over parks within one month. For several months,
  `1e6 * SUM(news_url) / SUM(records)`, with `records` summed over the months of `fact_month_gkg` once.
- Drill-across: aggregate each fact to the common grain first, then join. `fact_month_gkg` has no park: joining it
  to a park x month fact before summing counts each month's `records` once per park.

## Detail star (10_detail_star)

`databricks/notebooks/10_detail_star.py` adds seven tables to `workspace.nps_tourism`. Each source enters the
warehouse at its finest real grain, and a park x day fact sits between the transactions and the months of 09.
Visits stay monthly: the Park Service publishes them only by month. `dim_park` and `dim_month` of 09 are reused,
and the six tables of 09 stay the top of the roll-up. It ran on Databricks on 2026-12-01 (see
[On Databricks](#on-databricks)).

It reads Silver and the published tables of 09:
- `silver_reservations` (05) gives `dim_facility` and `fact_reservation`;
- `silver_gdelt_matches` and `silver_gdelt_files` (07) give `fact_news_match` and `fact_gkg_file`;
- `silver_holidays` (02) gives the holiday columns of `dim_date`;
- `dim_park`, `dim_month`, `fact_park_month_reservations`, `fact_park_month_news` and `fact_month_gkg` (09) give the
  park and month keys and the monthly totals that the reconciliation gates compare with.

It runs in the three steps of 09: build temporary views `stage_<table>`, check them with the gates, then publish.
A failed gate stops the run before any table is touched.

| Table | Grain | Rows expected by Tier 0 |
| --- | --- | --- |
| `dim_date` | one row per calendar day, whole years around every referenced date | 4,748 (2014-01-01..2026-12-31) |
| `dim_time_of_day` | one row per 15-minute UTC slot | 96 |
| `dim_facility` | one row per Recreation.gov facility | 90 (GRCA 5, GRSM 36, YELL 10, YOSE 22, ZION 17) |
| `fact_reservation` | one row per reservation with a stay start date: transaction grain | 7,537,757 |
| `fact_news_match` | one row per (GKG record, URL, park) | 636,731 |
| `fact_gkg_file` | one row per 15-minute GKG file of the GDELT master list | 403,694 |
| `fact_park_day` | one row per park x day of the 132 months of `dim_month` | 20,090 (5 x 4,018) |

The row counts are those of Tier 0 (`tests/check_detail_star.py expect`, below), recomputed with DuckDB from the
private pull and `data/landing`; the notebook prints its own counts when it runs on Databricks.

### Model

```mermaid
erDiagram
    dim_park ||--o{ dim_facility : "park_key"
    dim_park ||--o{ fact_reservation : "park_key"
    dim_facility ||--o{ fact_reservation : "facility_key"
    dim_date ||--o{ fact_reservation : "start_date_key"
    dim_date ||--o{ fact_reservation : "order_date_key"
    dim_time_of_day |o--o{ fact_reservation : "order_time_key"
    dim_park ||--o{ fact_news_match : "park_key"
    dim_date ||--o{ fact_news_match : "file_date_key"
    dim_time_of_day ||--o{ fact_news_match : "file_time_key"
    dim_date ||--o{ fact_gkg_file : "file_date_key"
    dim_time_of_day ||--o{ fact_gkg_file : "file_time_key"
    dim_park ||--o{ fact_park_day : "park_key"
    dim_date ||--o{ fact_park_day : "date_key"
    dim_month |o..o{ dim_date : "month_key, no declared FK (gate R10)"
    dim_date {
        INT date_key PK "YYYYMMDD"
        DATE calendar_date
        INT year
        INT quarter
        INT month
        INT month_key "YYYYMM"
        INT day_of_month
        INT day_of_week "1 = Sunday"
        STRING day_name
        INT is_weekend "0/1"
        INT fiscal_year "October to September"
        INT is_holiday "0/1, NULL in 2014"
        STRING holiday_name
        INT three_day_weekend "0/1, NULL in 2014"
    }
    dim_time_of_day {
        INT time_key PK "hour x 4 + minute / 15"
        INT hour_utc
        INT minute_utc
        STRING time_label
    }
    dim_facility {
        INT facility_key PK "rank of facility_id"
        STRING facility_id "natural key, unique"
        STRING facility_name
        INT park_key FK
    }
    fact_reservation {
        BIGINT reservation_key PK "degenerate"
        INT park_key FK
        INT facility_key FK
        INT start_date_key FK
        INT order_date_key FK
        INT order_time_key FK "NULL FY2015-FY2017"
        INT fiscal_year
        STRING family
        STRING inventory_type
        STRING use_type
        STRING product_id
        INT nights "additive over non-NULL rows"
        INT number_of_people "additive over non-NULL rows"
        DECIMAL total_paid "DECIMAL(10,2), additive"
        INT lead_days "non-additive"
        INT is_otb "0/1, additive"
    }
    fact_news_match {
        STRING record_id PK
        STRING url PK
        INT park_key PK, FK
        INT file_date_key FK
        INT file_time_key FK
        STRING source
        STRING matched_fields
        INT url_rule "0/1, additive"
        DOUBLE tone "non-additive"
    }
    fact_gkg_file {
        INT file_date_key PK, FK
        INT file_time_key PK, FK
        STRING status
        INT is_ok "0/1, additive"
        BIGINT records "additive"
        BIGINT malformed_rows "additive"
        BIGINT matched_rows "additive"
        BIGINT downloaded_bytes "additive"
        BIGINT decompressed_bytes "additive"
        DOUBLE scan_seconds "additive"
    }
    fact_park_day {
        INT park_key PK, FK
        INT date_key PK, FK
        BIGINT camping_otb "additive"
        BIGINT camping_stays "additive"
        BIGINT camping_paid0_stays "additive"
        BIGINT all_otb "additive"
        BIGINT all_stays "additive"
        BIGINT camping_site_nights "additive"
        BIGINT news_all "additive"
        BIGINT news_url "additive"
    }
```

`dim_park` and `dim_month` are the tables of 09 (see [Model](#model)). The dashed line is not a declared foreign
key: `dim_date` runs from 2014 to 2026, outside the 132 months of `dim_month`, so gate R10 proves the conformance
instead. A day of 2014 or 2026 has no `dim_month` row, so an inner join from `dim_date` to `dim_month` keeps only the
days of the 132 months.

### Tables

- `dim_date`: one row per day from January 1 of the earliest year to December 31 of the latest year among the stay
  start dates, order dates, GKG file days and months of `dim_month`. `date_key` = YYYYMMDD, computed from the date
  alone. It plays four roles: stay start and order date in `fact_reservation`, file day in the GDELT facts, park day
  in `fact_park_day`. Stay dates are calendar dates as booked; order and GDELT days are UTC days. Holidays come from
  `silver_holidays` by a LEFT JOIN on the date: 170 dates, none repeated, so the join never doubles a day.
  `is_holiday` and `three_day_weekend` are NULL in the years without an OPM table (only 2014 here): 0 would claim a
  day without a holiday.
- `dim_time_of_day`: the 96 quarter-hours of a UTC day. The GDELT keys are cut from the `file_ts` text, so no time
  zone enters them; the order slot is computed with the session time zone set to UTC. Local time (7 a.m. Pacific) is
  a conversion in the query: `make_timestamp_ntz` rebuilds the UTC instant, and
  `convert_timezone('UTC', 'America/Los_Angeles', ...)` converts it, as `databricks/queries/q03_release_rush.sql`
  does. On a `TIMESTAMP_NTZ` the session time zone plays no part.
- `dim_facility`: one row per facility, with its cleaned name (05) and its park. `facility_key` = the rank of
  `facility_id`, the rule of `park_key` in 09. It is not exported; the names of its 51 campgrounds are already in
  the committed `gold_facility_month_camping.csv`. Type 1: it holds each facility's current name and park, and keeps
  no history, because no result depends on one. The checks of 10 stop the run if a facility has two names or two
  parks; the facts carry `park_key` themselves; Q01 counts facilities by key, and only Q05 shows `facility_name`, as
  a label. MySQL keeps each facility's name from its newest file, and its loader stops if a facility changes park
  ([`a2_mysql_test.md`](week8/a2_mysql_test.md)); `silver_reservations` takes the name and park from there.
- `fact_reservation`: one row per reservation with a stay start date. The 48,477 rows without one (POS and Site rows
  of FY2015-FY2017) stay in Silver, as Gold leaves them out; 7,537,757 + 48,477 = 7,586,234. It keeps every analytic
  column of Silver: the park, facility, stay start, order date and 15-minute order slot as keys, and `fiscal_year`,
  `family`, `inventory_type`, `use_type`, `product_id`, `nights`, `number_of_people`, `total_paid`, `lead_days` and
  `is_otb`. The exact order second, `updated_at`, `order_updated_at`, `pull_date` and `_source_file` stay in Silver.
  `order_time_key` is NULL for the fiscal-year files without order times (FY2015-FY2017, 708,924 rows): their order
  times are all 00:00:00 UTC, which is the date only, not slot 0. `nights` is NULL without an end date (3,132,320
  rows, mostly tickets and lotteries).
- `fact_news_match`: one row per match of `silver_gdelt_matches`, the key (record, URL, park). A record that names
  two parks counts once in each, the basis of `news_all`. The 23,812 matches of 2026 stay, because `dim_date` covers
  2026; the monthly gates use the months of `dim_month` only. `themes` stays in Silver.
- `fact_gkg_file`: one row per GKG file of the master list (403,694: 403,565 ok, 128 missing on the server, 1 MD5
  mismatch). It puts the size of the scan into a table: 735,225,688 records, 2,888,883,328,865 bytes downloaded and
  9,057,213,789,353 decompressed. It has no park.
- `fact_park_day`: one row per park x day of the months of `dim_month`, the complete grid, so a day without a stay or
  a match has a row with 0. The measures of 09's monthly facts one level finer: the five reservation counts by stay
  start day (`camping_otb` and `all_otb` keep the monthly cut, ordered before day 1 of the stay's month), news
  matches by the UTC day of their file, and `camping_site_nights`, the camping reservations that occupy the night
  starting that day (6,120,109 over 2015-01-01..2025-09-30). The six reservation measures are NULL after the last
  published day, 2025-09-30 (460 rows), as the monthly counts are NULL after 2025-09. The two news counts are NULL on
  the 65 days of 2015-2025 without an ok GKG file (325 rows): 48 days before the first file on 2015-02-18 and 17 in the
  2025-06-15..2025-07-01 outage.

### The grain ladder

| Level | Reservations | News | GDELT scan | Visits |
| --- | --- | --- | --- | --- |
| Transaction or 15-minute file | `fact_reservation` | `fact_news_match` | `fact_gkg_file` | not published |
| Park x day | `fact_park_day` | `fact_park_day` | `fact_gkg_file` summed by day | not published |
| Park x month (09) | `fact_park_month_reservations` | `fact_park_month_news` | `fact_month_gkg` | `fact_park_month` |

Each step up is a `GROUP BY`, and the reconciliation gates prove the steps against the months of 09: the atomic
facts sum to them (R2, R6, R9), and so do the days of `fact_park_day` (R3, R7). The site-nights, which have no
monthly fact, are checked against the stay dates (R4). Day by day, `tests/check_detail_star.py compare-export`
recomputes `fact_park_day.csv` without Spark.

### Reconciliation gates

Ten gates must pass before anything is published. `EXCEPT ALL` both ways must return 0 rows, NULLs included. When
it does not, one more query names the columns that differ: a FULL OUTER JOIN of the two sides on the key.
- R1: every Silver reservation is accounted for (rows with a start date + undated = Silver rows, one row per
  `reservation_key`), and `fact_reservation` joined back to its dimensions gives the 15 analytic columns of the
  Silver rows with a start date, `end_date` rebuilt as start + `nights`.
- R2: `fact_reservation` summed to park x month equals the five counts of `fact_park_month_reservations` in all 660
  rows, NULL after 2025-09 included; no park-month with reservations lies outside it.
- R3: `fact_park_day` summed to park x month equals the same five counts.
- R4: `SUM(camping_site_nights)` equals the nights computed from the stay dates without expanding them, from
  2015-01-01 to the earlier of the last published day and the last day of `dim_month` (2025-09-30 here); and the
  camping `nights` sum equals Silver (6,149,047). The filter `nights IS NOT NULL` leaves the 231 open-ended camping
  stays out explicitly. The formula's other end test, start + `nights` after 2015-01-01, is NULL for them, so it
  drops them as well: Tier 0 gives 6,120,109 with the filter and without it. A formula that kept them would count
  them to the window end, because `LEAST` and `GREATEST` skip NULLs; Tier 0 gives 6,510,054 for one.
- R5: `fact_news_match` has the rows of `silver_gdelt_matches`, `SUM(url_rule)` = the Silver rows with
  `url_rule = 1`, and joined back (with `file_ts` rebuilt from the date and the slot) it gives the 8 columns of
  Silver.
- R6: `fact_news_match` summed to park x month equals all four columns of `fact_park_month_news`, the per-million
  shares included (the formula of 07 on the same integers).
- R7: `fact_park_day` summed to park x month equals `news_all` and `news_url` of `fact_park_month_news`, including the
  5 NULL rows of 2015-01; no match lies on a day whose news is NULL.
- R8: per GKG file, the match rows of `fact_news_match` equal `matched_rows` of `fact_gkg_file`, every file with a
  match is in `fact_gkg_file`, and it is ok.
- R9: `fact_gkg_file` has the rows of `silver_gdelt_files`; joined back (with `file_ts` rebuilt from the date and
  the slot) it gives the Silver rows in all its columns: `status`, `is_ok`, `records` (`rows_read` of the ok files,
  0 for the others), `malformed_rows`, `matched_rows`, the two byte counts and `scan_seconds`. Summed to months it
  equals all six columns of `fact_month_gkg` (132 months; 2015-01 is 0, never NULL).
- R10: the days of `dim_date` summed to the months of `dim_month` give its `month_start`, `days_in_month`,
  `weekend_days`, `holiday_count` and `three_day_weekend_count`; and the holidays of those months in `dim_date`
  equal the rows of `silver_holidays` (115).

The other gates, before the reconciliation gates:
- pre-flight: the tables of 09 exist with their columns (on Unity Catalog with `pk_dim_park` and `pk_dim_month`),
  and each Silver input has the expected columns in order; otherwise the run stops with "Run 09_star_schema first";
- one comment per column; row counts (every day from the first to the last, 96 slots, one facility per
  `facility_id`, each atomic fact the rows of its Silver table, parks x days in `fact_park_day`);
- keys: every primary key unique and never NULL, `facility_key` = rank of `facility_id`, the smart keys equal a
  recomputation, no NULL in the NOT NULL columns, and each documented NULL exactly where its rule says;
- no orphan in the 13 foreign keys; row rules (a reservation in the park of its facility, `is_otb` and `lead_days`
  from the dates, flags 0 or 1, `is_ok` = 1 exactly for status ok, on-the-books stays <= stays);
- time zone: the session is UTC and `TO_DATE(ordered_at)` = `ordered_date_utc` in every Silver row;
- totals: the additive sums of each fact equal Silver; the counts for the slides are printed, never a reservation,
  park-day or facility value.

Four values are computed once, printed and written into the views as literals: the `dim_date` bounds, the fiscal
years whose file has order times, the last published day (September 30 of the newest fiscal year, the rule of 05),
and the first and last day of the months of `dim_month`. Every key is deterministic: smart keys (`date_key`,
`time_key`, the GDELT keys), ranks over a unique natural key (`facility_key`), or the Silver keys.

### Publish and constraints

After every gate has passed, 10 drops the foreign keys of its previous run by name and the primary keys of its
tables with `CASCADE`, replaces the seven tables from the views, and checks each against its view (`EXCEPT ALL` both
ways). On Unity Catalog it then declares a comment on every column (with the additivity of each measure), NOT NULL
columns, 7 primary keys and 13 foreign keys named `fk_<table>_<column>`, and reads them back from
`information_schema`, expecting exactly 7 and 13 on its tables. The foreign keys to `dim_park` belong to the tables
of 10, so the read-back of 09 does not count them; a rerun of 09 drops them with its `CASCADE`, and the next run of
10 declares them again.

### Privacy

`fact_reservation` is row level, in the same class as `silver_reservations`. Its table comment says "Row level,
private: never exported"; it has no export cell and the notebook never displays it. It holds no person fields.
Dashboard and Genie datasets on it must be aggregate queries (an aggregate with no `GROUP BY`, or a `GROUP BY`
on no row-level column; never an aggregate that returns the values, such as `COLLECT_LIST`), because a viewer can
download a dataset's result.
The only file 10 writes is `fact_park_day.csv` (park x day counts of stays, site-nights and news matches, with no
order date and no amount paid), written and read back with the `export()` function of 05 and 07.

In the local tests below, the sample CSVs and Spark's scratch files hold reservation rows. They were written only to
the git-ignored `data/work/detail_local/`, and the scratch files were deleted after each run.
`tests/check_detail_star.py sample` refuses an output folder outside `data/work/detail_local/`.
When `silver_reservations` is an input, `tests/run_notebook_local.py` refuses its CSV or an `--out` folder outside
`data/work/`.

### On Databricks

On 2026-12-01, 09 and then 10 ran on Databricks from the Git folder at commit 7b910d1, each with Run all. The
exported cells equal the committed notebooks (23 of 23 and 37 of 37). The outputs are in `docs/star_runs/`.
- 09: every gate passed in 228 s of cell time. The six tables were published (the first run: no table existed
  before), and 49 column comments, 28 NOT NULL columns, 6 primary keys and 7 foreign keys were declared and read
  back from `information_schema`, with `enforced = NO` for the keys.
- 10: every gate passed in 394 s of cell time: row counts 4,748 / 96 / 90 / 7,537,757 / 636,731 / 403,694 /
  20,090, keys and documented NULLs, 13 foreign keys without orphans, row rules, the UTC session, R1-R10 and the
  totals. The seven tables were published with 67 column comments, 51 NOT NULL columns, 7 primary keys and 13
  foreign keys, read back from `information_schema`.
- `fact_park_day.csv` (20,090 rows, `docs/star_runs/fact_park_day.csv`) equals the full-scale recomputation of
  `tests/check_detail_star.py compare-export`: 0 rows differ in each of the 8 measures, with the same NULL rows
  (460 and 325) and the same sums.

### Testing before Databricks

Before that, on 2026-12-01, 10 was tested locally in three steps. The commands of steps 1 and 2 are
in [How to run](run_and_test.md#how-to-run); step 3 is described below.
1. Tier 0, without Spark. `tests/check_detail_star.py expect` (DuckDB 2.0.0, pandas 2.2.3) recomputes the expected
   numbers of 10 at full scale from the private pull and `data/landing`. It writes the Silver rules of 02, 05 and 07
   and the table rules of 10 again in DuckDB and Python, and prints counts and sums only. All 54 values that the
   design measured came out the same: the row counts above, the documented NULLs (708,924 / 3,132,320 / 460 / 325),
   the 6,120,109 site-nights, the scan totals and the R2 totals. The 18 rules that must hold (no NULL in a NOT NULL
   column, no facility with two names or parks, every file with a match ok, ...) hold. The roll-ups R2, R3, R6, R7
   and R9 equal the committed exports of 05 and 07 (`gold_park_month_reservations.csv`, `gold_month_gkg.csv`,
   `gold_park_month_news.csv`): 0 rows on either side, largest difference 0. No 24-column `gold_park_month` is
   committed, so R10 is compared with 02's calendar rules applied to the OPM file: 0 rows on either side, 115
   holidays. The run took about 2 minutes.
2. One local PySpark run of 09 then 10, in one Spark session, with `tests/run_notebook_local.py` (PySpark 4.3.0,
   Java 21, `local[2]`, 1 GB driver). Every table is a temporary view there, and the Unity Catalog statements are
   skipped. The inputs are a consistent sample that `tests/check_detail_star.py sample` wrote:
   - `silver_reservations`: the reservations with `reservation_key % 100 = 7`, plus every dated camping stay without
     an end date (76,091 rows);
   - `silver_gdelt_files`: 5% of the GKG files (by a CRC32 of `file_ts`) plus every file that is not ok (20,415), and
     `silver_gdelt_matches`: every match of those files (32,420);
   - `silver_holidays`: all 170 rows;
   - the inputs of 09, `gold_park_month_reservations`, `gold_month_gkg` and `gold_park_month_news`, recomputed from
     the same sample with the rules of 05 and 07, and a `gold_park_month` stand-in with the real 660 keys, 02's
     calendar columns and synthetic visits, search interest and weather.

   Every gate of 09 and of 10 passed, both publish checks passed, and `fact_park_day.csv` was written (20,090 rows).
   The counts that 10 printed equal those that the sample mode printed, and `compare-export --sample-dir` found 0
   differences in the file. The run took 56 minutes.
3. Four planted faults, each in a local run of 09 then 10 like step 2, had to stop the run at a gate before the
   publish step of 10. Each did, and 09 passed in each run:
   - a sample reservation with a 2014 stay start moved to another park, so its facility has rows in two parks
     (`tests/check_detail_star.py sample --fault facility_two_parks`): stopped at the row-count gate,
     `dim_facility: 89 rows, 88 distinct facility_id` (18 minutes);
   - a match of a 2026 GKG file added while the file itself is not in `silver_gdelt_files`
     (`sample --fault match_without_file`): R1 to R7 passed, and R8 stopped the run, `1 GKG files with match rows
     have no row in fact_gkg_file` (44 minutes);
   - a copy of 10 whose `fact_park_day` leaves out the day 2024-02-29: stopped at the row-count gate,
     `fact_park_day: 20,085 rows, 5 parks x 4,018 days = 20,090` (18 minutes);
   - a copy of 10 whose `fact_gkg_file` rounds `scan_seconds` to whole seconds, a column that no other gate
     compares: R1 to R8 passed, and the round trip of R9 stopped the run, `20,221 rows on one side only, 20,221 on
     the other; keys on one side only: 0 and 0; columns that differ for the same key: ['scan_seconds']` (45 minutes).

   The two sample faults lie outside the months of 09 (2014 and 2026), so the inputs of 09 recomputed from the
   faulty sample did not change. The two copies of 10 change one line each; they were made by a scratch script
   that is not in the repository.

Not tested before Databricks: the Unity Catalog statements (constraints, column comments, NOT NULL, the
`information_schema` read-back) and a Spark run at full scale. At full scale, the gates of the notebook decide on
Databricks.

### Aggregating the detail measures

- Counts of rows, `SUM` over any dimension: stays = `COUNT(*)` of `fact_reservation`, matches = `COUNT(*)` of
  `fact_news_match`, files listed = `COUNT(*)` of `fact_gkg_file`, and every count of `fact_park_day`.
- `is_otb`, `url_rule`, `is_ok`: 0/1 flags; `SUM` counts the rows that have them (`SUM(url_rule)` = `news_url`,
  `SUM(is_ok)` = `files_ok`). `is_otb` keeps the monthly cut, day 1 of the stay month, at every grain.
- `nights`, `number_of_people`: `SUM` over the non-NULL rows. `total_paid`: `SUM`, gross. `lead_days`, `tone`: `AVG`,
  `MIN`, `MAX` or percentiles, never `SUM`.
- `fact_gkg_file` has no park. Sum it by day, hour or month first, then join to a park fact; news per million records
  at any grain = `1e6 * SUM(news_url) / SUM(records)`, each summed at the same grain first.
- `camping_site_nights` counts a stay once per night it occupies, so it measures occupancy, not arrivals: do not add
  it to `camping_stays` or compare the two as if they were the same count.
- The reservation counts of `fact_park_day` are NULL after 2025-09-30, the news counts on days without an ok GKG
  file. `SUM` skips NULLs, so a total over such days is not a full count; a month whose days are all NULL sums to
  NULL, as its row in 09 is.
- `order_time_key` and `file_time_key` are UTC slots. For local time, rebuild the UTC instant from the date and the
  slot with `make_timestamp_ntz` and convert it with `convert_timezone('UTC', 'America/Los_Angeles', ...)` before
  grouping, as `q03_release_rush.sql` does; on a `TIMESTAMP_NTZ` the session time zone plays no part.
- Visits are monthly only: compare a day measure with visits after summing it to the month.
