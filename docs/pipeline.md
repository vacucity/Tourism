# Pipeline in detail

Each part of the project, how it was built and how it was checked, with the evidence of its runs. The
overview is in the [README](../README.md).

## Status

The state of the project on 2026-12-06.

| Part | Status | Details |
| --- | --- | --- |
| NPS, NOAA, OPM and Google Trends feeds | Built | Landed in `data/landing/`. They feed Bronze, Silver and Gold in Databricks |
| GDELT 2.0 GKG archive scan, the dataset for the course's 5 TB rule | Built, full archive scanned | 403,565 files, 2,888.87 GB zipped and 9,057.21 GB decompressed, 735,225,688 records, 636,731 park matches |
| GDELT tables in the lakehouse | Built | `07_gdelt_news` ran on Databricks on 2026-11-17 with every gate passing: `gold_month_gkg` (132 rows) and `gold_park_month_news` (660 rows, news_all 612,919, news_url 174,604). `tests/check_gdelt_gold.py` recomputes both exports from `data/landing` without Spark: MATCH, largest difference 0 |
| Reservations in MySQL (3NF) | Built | FY2015–FY2025: 7,586,234 reservations and 7,243,035 orders. The reconciliation difference is 0 in all 55 (fiscal year, park) rows |
| Incremental extract, MySQL to Parquet | Built | One full pull of 7,586,234 rows. A second run found no new or changed rows |
| Databricks Bronze, Silver and Gold | Built: ran on Databricks, by hand and in the Job | Notebooks 00–08 ran by hand from a Databricks Git folder. On 2026-12-02 the Job ran 00–05 and 07 again, with the gates added to 02 and 03 |
| Star schema in Databricks | Built: ran on Databricks on 2026-12-01, every gate passed | `09_star_schema` builds `dim_park`, `dim_month`, `fact_park_month`, `fact_park_month_reservations`, `fact_month_gkg` and `fact_park_month_news` from the Gold tables. Gates check the star before the tables are replaced and stop the run on a failure. On Databricks every gate passed, and 6 primary keys and 7 foreign keys were declared. A local PySpark run with `tests/run_notebook_local.py` passes every gate; its `gold_park_month` input is a stand-in with the real 660 keys and synthetic visits, search interest, weather and holiday counts |
| Detail star in Databricks | Built: ran on Databricks on 2026-12-01, every gate passed | `10_detail_star` adds the detail under the star: one row per reservation with a stay start date (7,537,757 of 7,586,234), per news match (636,731) and per GKG file (403,694), a park x day fact (20,090 rows) and three dimensions. Ten reconciliation gates must show that these add up to the monthly facts of 09 before anything is published. On Databricks every gate passed, and the exported `fact_park_day.csv` equals a recomputation from the private pull in all 20,090 rows. Tested locally before that: a check without Spark recomputed every expected number at full scale, and its roll-ups equal the committed exports; a local PySpark run of 09 then 10 on a sample passed every gate, and four planted faults each stopped such a run before 10 published. See [Detail star in Databricks](#detail-star-in-databricks) |
| Queries on the star | Built: ran on Databricks on 2026-12-02; the results equal an independent recomputation | Eight analytic queries in `databricks/queries/`, run by `11_queries`, answer the project question from the star; each result is a small aggregate. On Databricks every check passed, and `tests/check_queries.py`, which recomputes all eight without Spark, gives the same values in every cell. The results are in [`docs/star_runs/queries/`](star_runs/queries/) and [`docs/queries.md`](queries.md). See [Queries](#queries) |
| Snowflake star schema | History: the trial expired | `01`–`05` ran in Snowflake in November and passed: `DIM_PARK`, `DIM_MONTH` and `FACT_PARK_MONTH`, loaded from `gold_park_month`; `FACT_PARK_MONTH_RESERVATIONS`, loaded from `gold_park_month_reservations`. All 11 checks of `05_checks_reservations.sql` passed, and a rerun of the MERGE changed 0 rows. `06_load_news.sql` and `07_checks_news.sql` were written and emulated in DuckDB, never run in Snowflake. The scripts stay in `snowflake/` for reference |
| Week 8 test A1 (GDELT) | 3 of 4 conditions met | Precision is 34 of 100. Part 2, a pre-registered check of the URL rule on 200 fresh matches, is not met: P = 0.5022 against the bar 0.90, and all five parks are below the bar. 86 of the 200 rows, whose pages showed no text, count as 0. See [`a1_part2_result.md`](week8/a1_part2_result.md) |
| Week 8 test A2 (reservations) | Passed | Part 1: the load checks pass. Part 2: in a pre-registered forecast test, reservations lowered held-out error in 3 of 5 parks, the minimum the proposal set |
| News forecast test | Descriptive, marked below the precision bar | A pre-registered test with A2's model and the news signal swapped in, run once on Databricks on 2026-11-28. News coverage of the month before lowered held-out error in 2 of 5 parks, YOSE (MAPE 8.08 against 8.19) and ZION (12.31 against 12.40); 3 were needed. The URL rule's precision P = 0.5022 is below the 0.90 bar, so the whole result is marked below the bar. See [`news_test_result.md`](week8/news_test_result.md) |
| Databricks Job | Built: ran on Databricks on 2026-12-02, every task succeeded | `databricks.yml` and `databricks/jobs/nps_pipeline.job.yml` define one job of 10 notebook tasks, 00 to 11 without the run-once tests 06 and 08. A failed gate fails its task, and the tasks after it do not run. Deployed from the workspace, it ran once: all 10 tasks succeeded, 932 seconds from start to end. The run report is in [`docs/job_runs/`](job_runs/). `tests/check_job_yaml.py` checks the definition offline. See [Databricks Job](#databricks-job) |
| Dashboard | Built as code; its datasets ran on Databricks on 2026-12-03 | `src/dashboard_build.py` writes `databricks/dashboard/nps_tourism.lvdash.json`, an AI/BI dashboard of 4 pages and 34 widgets on 10 datasets: seven SQL files in `databricks/dashboard/datasets/` and the queries q02, q03 and q07. Page 1 gives the answer and the held-out results of both forecast tests. On Databricks, from commit 50c83f3, `12_dashboard_check` ran the ten datasets, and every result equals the committed files; the results are in [`docs/star_runs/dashboard/`](star_runs/dashboard/). `tests/check_dashboard.py` checks the file offline. See [Dashboard](#dashboard) |
| Claude + MCP | Built; its check runs in CI | `src/mcp_server.py`, an MCP server for Claude: 20 tables (the five parks of `src/ingest/parks.py` and 19 committed CSV files) in a temporary DuckDB database file that a worker process opens read-only, then no file, network or extension access and a read-only transaction for every query; a query over 30 s, or one that crashes DuckDB, ends only the worker; three read-only tools (`list_tables`, `describe_table`, `run_sql`). `.mcp.json` registers it for Claude Code; the `Dockerfile` builds its image. `tests/check_mcp.py` checks it through a real MCP client session, as a local process and in the container. See [Claude + MCP](../README.md#claude--mcp) |
| CI with GitHub Actions | Passing | `.github/workflows/ci.yml`, see [CI](run_and_test.md#ci). Four jobs: `offline-checks`, with the two Job checks, the dashboard check, the demo page check and the MCP server check, `mcp-docker`, `notebooks-01-03-local` and `notebook-07-local`. On 2026-12-06 all 26 finished runs on GitHub, #1 to #26, had passed |

## Architecture as built

```mermaid
flowchart LR
  subgraph feeds["Small feeds (src/ingest)"]
    F1["NPS, NOAA, OPM,<br/>Google Trends"]
  end
  subgraph gdelt["GDELT scan (laptop)"]
    G1["gdelt_gkg.py scan:<br/>download, MD5, match,<br/>discard raw file"] --> G2["export:<br/>matches, daily, audit"]
  end
  subgraph oltp["Reservations (laptop)"]
    R1["ridb_download.py<br/>11 yearly zips"] --> R2["load_mysql.py<br/>MySQL 3NF replay"] --> R3["extract_reservations.py<br/>Parquet + manifest"]
  end
  F1 --> L["data/landing (git)"]
  G2 --> L
  L -->|00_setup| V["Databricks landing Volume"]
  R3 -->|upload by hand| V
  V -->|01 / 05 / 07| B["Bronze"] -->|02 / 05 / 07| S["Silver"] -->|03 / 05 / 07| GD["Gold"]
  GD -->|06 / 08| T["Forecast tests:<br/>A2, news"]
  GD -->|09| ST["Star schema in Databricks:<br/>dim_park, dim_month, 4 facts"]
  S -->|10| DS["Detail star in Databricks:<br/>3 dimensions, 4 facts"]
  ST -->|10| DS
  T --> D["AI/BI dashboard<br/>(Databricks)"]
  ST --> D
  DS --> D
  GD -.->|04 / 05: CSV, upload by hand,<br/>November 2026| SF["Snowflake star schema<br/>(trial expired)"]
```

The numbers on the arrows are the Databricks notebooks, `00_setup` to `10_detail_star`; the dashboard's datasets
read the star and the forecast test results directly. The dotted arrow is history. The [Databricks Job](#databricks-job) runs 00 to 05, 07 and 09 to 11
as one run; it ran on 2026-12-02.

How the build differs from the proposal:
- **The star schema is in Databricks**, built from the Gold tables by `09_star_schema`. It was first built in
  Snowflake, from Gold exported as CSV files (`gold_park_month.csv`, `gold_park_month_reservations.csv`) and
  uploaded by hand rather than loaded as Parquet, until the Snowflake trial expired.
- **The reservation watermark** is the reservation key for new rows, plus `updated_at` for changed rows, not the
  order time. A later fiscal-year file adds older orders, so order time cannot mark what is new.
- **The GDELT filter** is a resumable batch scan of the whole archive, not a stream of new 15-minute files.
- **MySQL** holds all eleven fiscal years. The proposal's Week 8 test loaded only FY2017 and FY2024, and the A2
  signal is computed from MySQL rather than from the files.
- **The A2 signal** counts only camping reservations on the books at the start of the month; the proposal says
  reservations. Camping is the only reservation family found in every file FY2015–FY2025 for GRCA, GRSM, YOSE and
  ZION. Counting all reservation types instead (secondary check S4), the reservations lower the error in 1 of 5
  parks.
- **Google Trends** search interest is a fourth small feed. The proposal does not list it.
- **The scanned archive** has 403,694 listed files rather than 402,046, because it runs through 2026-11-08.

## What each part does

### Small feeds
`src/ingest/parks.py` holds the five parks, their NOAA station pairs and their Google Trends topics. Each feed
script saves the values as received, without cleaning, to `data/landing/<source>/pull_date=YYYY-MM-DD/`:
- `nps_visitation.py`: the NPS IRMA API, one JSON file per park;
- `noaa_weather.py`: NOAA GSOM, one JSON file per station;
- `federal_holidays.py`: the OPM holiday tables, one CSV file;
- `google_trends.py`: Google Trends, one CSV file.

### GDELT scan
`src/ingest/gdelt_gkg.py` processes each 15-minute GKG file in a date range.
- It downloads the file, checks its MD5 against the master list, and unzips it in memory.
- It keeps the records that name a park, counts all records per day, writes one audit row per file to a local
  SQLite database, and discards the file. A stopped scan resumes where it left off.
- The full scan covered the files listed from 2015-02-18 to 2026-11-08, on one laptop. The first pass took 24.5
  hours at 32.7 MB/s, and one rerun retried the 129 files that had not passed.
- Of 403,694 listed files, 403,565 passed. 128 are missing on the server and 1 fails its MD5 check.
- Matches per park: YELL 280,730, YOSE 184,569, GRSM 60,776, GRCA 59,948, ZION 50,708.
- The exports are in `data/landing/gdelt_matches`, `gdelt_daily` and `gdelt_audit`. The runbook is
  [`docs/gdelt_scan.md`](gdelt_scan.md).

### Reservations: MySQL and the extract
- `src/ingest/ridb_download.py` downloads the RIDB yearly zips.
- `mysql/01_schema.sql` defines 8 InnoDB tables in third normal form, with primary keys, foreign keys and CHECK
  constraints.
- `src/load_mysql.py` streams each zip and keeps the rows of the five parks. It merges the two file layouts into one.
  It replays each fiscal-year file's bookings in order-time order, oldest file first, as idempotent upsert
  transactions. Invalid rows go to a rejects file.
- `mysql/02_checks.sql` reconciles every (fiscal year, park) with the source counts, and checks orphans, duplicates
  and constraints.
  - The FY2015–FY2025 load read 66,730,835 CSV rows and stored 7,586,234 reservations.
  - Every check is 0, and a rerun of all eleven years inserted or changed 0 orders and 0 reservations.
- `src/extract_reservations.py` reads MySQL in one read-only snapshot.
  - It writes typed Parquet files and a `_manifest.json` with the watermarks and counts.
  - It publishes the pull folder only after the rows written equal MySQL's counts.

### Databricks lakehouse
The notebooks run in order from a Databricks Git folder of this repo, in catalog `workspace`, schema `nps_tourism`.

| Notebook | Builds |
| --- | --- |
| `00_setup` | The schema, the `landing` and `exports` Volumes, and a copy of `data/landing/` into the landing Volume |
| `01_bronze` | `bronze_nps_visitation`, `bronze_weather`, `bronze_holidays`, `bronze_search_trends`: raw strings, with the pull date, source file and load time |
| `02_silver` | Typed, deduplicated tables, ending in `silver_park_month`: 660 rows of visits, weather, holidays and search interest. Gates at the end, added for the Job; they passed in its run on 2026-12-02 |
| `03_gold` | `gold_park_month`: 660 rows, 24 columns, adding park names, year-over-year change, a rolling 12-month total and each month's share of the year. Gates at the end, added for the Job; they passed in its run on 2026-12-02 |
| `04_export_gold` | `gold_park_month.csv` in the `exports` Volume, checked by reading it back |
| `05_reservations` | `bronze_ridb_reservations`, `silver_reservations` (7,586,234 rows), `gold_facility_month_reservations` and `gold_park_month_reservations` (660 rows), with row-count gates against the manifest |
| `06_forecast_test` | The A2 part 2 test: `a2_forecast_summary` (65 rows) and `a2_forecast_monthly` (645 rows) |
| `07_gdelt_news` | `bronze_gdelt_*`, `silver_gdelt_*`, `gold_month_gkg` (132 rows) and `gold_park_month_news` (660 rows), from the GDELT exports |
| `08_news_test` | The news forecast test, run once: `news_forecast_summary` (55 rows) and `news_forecast_monthly` (645 rows) |
| `09_star_schema` | The star schema: `dim_park`, `dim_month`, `fact_park_month`, `fact_park_month_reservations`, `fact_month_gkg` and `fact_park_month_news`. Ran on Databricks on 2026-12-01 |
| `10_detail_star` | The detail under the star: `dim_date`, `dim_time_of_day`, `dim_facility`, `fact_reservation`, `fact_news_match`, `fact_gkg_file` and `fact_park_day`, and the export `fact_park_day.csv`. Ran on Databricks on 2026-12-01 |
| `11_queries` | Runs the eight queries of `databricks/queries/` on the star, checks and displays each result, and exports one CSV per query and `queries.zip`. Ran on Databricks on 2026-12-02 |
| `12_dashboard_check` | Builds the [dashboard](#dashboard) from the Git folder, runs its ten datasets on the star and on the forecast test summaries of 06 and 08, compares each result with the committed files and exports one CSV per dataset and `dashboard.zip`. Ran on Databricks on 2026-12-03 |

05 and 06 need the private reservation pull, uploaded by hand to `landing/ridb_reservations/`. 09 needs the Gold
tables of 03, 05 and 07. 10 needs the Silver tables of 02, 05 and 07 and the tables of 09. 12 runs after 11, on
the tables of 09 and 10 and the test summaries of 06 and 08. The [Databricks Job](#databricks-job) runs all of them except 06, 08 and 12 in this order.

### Star schema in Databricks
`databricks/notebooks/09_star_schema.py` builds the star schema in `workspace.nps_tourism` from four Gold tables.
It ran on Databricks on 2026-12-01 from commit 7b910d1: every gate passed, the six tables were published, and
49 column comments, 28 NOT NULL columns, 6 primary keys and 7 foreign keys were declared and read back from
`information_schema`. The output is in [`docs/star_runs/09_star_schema.html`](star_runs/09_star_schema.html).
- `dim_park` (5 rows) and `dim_month` (132 rows) come from `gold_park_month`. `park_key` is the rank of `park_code`
  in alphabetical order, so a rerun gives every park the same key.
- `fact_park_month` (660 rows) holds the visit, search and weather measures of `gold_park_month`.
- `fact_park_month_reservations` (660 rows) holds the reservation counts of `gold_park_month_reservations`.
- `fact_month_gkg` (132 rows) holds the GKG files and records of each month from `gold_month_gkg`: the denominator
  of the news shares. `fact_park_month_news` (660 rows) holds the news counts and shares of `gold_park_month_news`.
  The shares sum over parks within one month only. Over several months, divide the summed count by the `records`
  of `fact_month_gkg` summed over the months once, not once per park.
- Build, check, publish: the star is first built as temporary views. Gates compare the views with the Gold tables
  of the same run and stop the run on a failure, before any table is replaced: row counts, unique keys, no orphan
  keys, 1:1 keys between the facts, `month_name` and `quarter` consistent with `month`, every value equal to Gold
  (`EXCEPT ALL` both ways returns 0 rows; on a difference the gate names the columns that differ), and equal totals.
  A failed gate leaves the tables of the previous run as they were. After every gate has passed, the six tables
  are replaced from the views and checked against them; the Gold tables must not change during the run. Then the
  notebook declares column comments with the additivity of each measure, NOT NULL columns, and PRIMARY KEY and
  FOREIGN KEY constraints in Unity Catalog. Unity Catalog does not enforce the primary and foreign keys; the gates
  test them.
- A local run on PySpark with `tests/run_notebook_local.py --all-columns` passes every gate and the publish check.
  There every table is a temporary view and the Unity Catalog statements are skipped. The inputs are the committed
  reservation and news CSVs and a `gold_park_month` stand-in with the real 660 keys and synthetic visits, search
  interest, weather and holiday counts: no 24-column export of `gold_park_month` is committed. Six planted faults
  each stop the run. A park with two names, an unknown park, an orphan month in the reservations, NULL
  `camping_otb` values turned into 0, and month names written in full (`January`) stop it at a gate, before the
  publish step. A publish step that leaves out a park stops it at the publish check.

### Detail star in Databricks
`databricks/notebooks/10_detail_star.py` adds the detail under the monthly star: each source at its finest real
grain, and a park x day fact between the transactions and the months. Visits stay monthly, because the Park Service
publishes them only by month. It ran on Databricks on 2026-12-01, after 09 (output:
[`docs/star_runs/10_detail_star.html`](star_runs/10_detail_star.html)). Run it after `09_star_schema`,
always in that order.
- Dimensions: `dim_date` (one row per day, 2014-01-01..2026-12-31: 4,748 days, with the federal holidays of
  `silver_holidays`), `dim_time_of_day` (96 UTC quarter-hours) and `dim_facility` (90 Recreation.gov facilities).
  `dim_park` and `dim_month` of 09 are reused.
- Atomic facts: `fact_reservation`, one row per reservation with a stay start date (7,537,757 of the 7,586,234 Silver
  rows; the 48,477 without one stay in Silver, as in Gold); `fact_news_match`, one row per (GKG record, URL, park)
  (636,731); `fact_gkg_file`, one row per 15-minute GKG file (403,694), which records the 735,225,688-record,
  9.06 TB scan.
- `fact_park_day`: one row per park x day of the 132 months (20,090), with the five monthly reservation counts by
  stay start day, the camping site-nights (6,120,109 over 2015-01-01..2025-09-30) and the two news counts.
- The grain ladder is transaction or 15-minute file -> park x day -> park x month. Before the reconciliation gates
  run the column, row-count, key and NULL, orphan, row-rule and time-zone gates (the first four as in 09). Then ten
  reconciliation gates must pass before anything is published: every Silver row is accounted for, each atomic fact
  joined back to its dimensions gives its Silver rows in the Silver columns it keeps (`EXCEPT ALL` both ways returns
  0 rows; for `fact_reservation`, the rows with a stay start date), the atomic facts and the days sum exactly to
  `fact_park_month_reservations`, `fact_park_month_news` and `fact_month_gkg` of 09, the site-nights equal a count from
  the stay dates, per GKG file the matches equal the audit, and the days of `dim_date` sum to the calendar columns of
  `dim_month`.
- `fact_reservation` is row level and private, like `silver_reservations`: it is never exported or displayed, and
  dashboard datasets on it must be aggregate queries (an aggregate with no `GROUP BY`, or a `GROUP BY` on no
  row-level column; never an aggregate that returns the values, such as `COLLECT_LIST`). The only file 10 writes is
  `fact_park_day.csv`, park x day counts.
- On Databricks on 2026-12-01, from commit 7b910d1, every gate passed, the ten reconciliation gates included.
  The seven tables were published with 67 column comments, 51 NOT NULL columns, 7 primary keys and 13 foreign
  keys, read back from `information_schema`. The export `fact_park_day.csv` (20,090 rows, committed as
  [`docs/star_runs/fact_park_day.csv`](star_runs/fact_park_day.csv)) equals the full-scale recomputation
  of `tests/check_detail_star.py compare-export` in all 8 measures: 0 rows differ.
- Tested locally on 2026-12-01, before the Databricks run:
  - `tests/check_detail_star.py expect` (DuckDB, no Spark) recomputed the expected numbers of 10 at full scale from
    the private pull and `data/landing`, with the Silver rules of 02, 05 and 07 written again. All 54 values that
    the design measured came out the same, among them the row counts above. Its roll-ups equal the committed
    exports `gold_park_month_reservations.csv`, `gold_month_gkg.csv` and `gold_park_month_news.csv` in every row.
  - One local PySpark run of 09 then 10 on a consistent sample passed every gate of both notebooks and both publish
    checks, and wrote `fact_park_day.csv`, which equals the recomputation from the sample. The sample: 1% of the
    reservations plus every open-ended camping stay, 5% of the GKG files plus every file that is not ok, and their
    matches; three Gold inputs of 09 recomputed from the sample, and a `gold_park_month` stand-in with the real keys
    and synthetic visits.
  - Four planted faults each stopped a local run before the publish step of 10: a facility with rows in two parks
    and a `fact_park_day` without the day 2024-02-29 at the row-count gate, a match whose GKG file is missing from
    `silver_gdelt_files` at R8, and a `fact_gkg_file` with `scan_seconds` rounded at the R9 round trip.
- The model, the gates, the tests and how to aggregate each measure are in
  [`docs/star_schema.md`](star_schema.md#detail-star-10_detail_star).

### Queries
Eight queries answer the project question from the star. Each is one file of plain Spark SQL in
`databricks/queries/` that reads only the 13 tables of 09 and 10, by their full names, so that it can also run in
the SQL editor or as an AI/BI dashboard dataset (q02, q03 and q07 are datasets of the [dashboard](#dashboard)). Each returns a small aggregate (5 to 50 rows): per
park or coarser, and public facility names in q05. `databricks/notebooks/11_queries.py` runs every file, checks the
text (one statement, star tables only) and the result (at most 200 rows, no column named like a row-level column of
`fact_reservation` or `fact_news_match`), displays it, and exports one CSV
per query and `queries.zip` to `/Volumes/workspace/nps_tourism/exports/queries/`. It ran on Databricks on
2026-12-02 from commit a4c66ef, and every check passed. The output is in
[`docs/star_runs/11_queries.html`](star_runs/11_queries.html) and the eight CSV files are in
[`docs/star_runs/queries/`](star_runs/queries/).

The results below are those of the Databricks run. `tests/check_queries.py`, an independent recomputation in
DuckDB and pandas (not the query text) from the private pull, `data/landing` and the committed exports, gives
the same values in every cell. Each query, its techniques and its result (in full for Q03
and Q07, as a summary for the others) are in [`docs/queries.md`](queries.md); the full results are the CSV files in
[`star_runs/queries/`](star_runs/queries/).

| Query | Question | Techniques | Result |
| --- | --- | --- | --- |
| `q01_fiscal_year_recovery` | Through the 2020 closures and after, did camping and news move with visits, year by year? | Drill-across of six facts at park x fiscal year; `LAG` and `MAX(CASE ...)` over named windows | FY2025 against FY2019 = 100: visits 74.6 (GRCA), 94.6 (GRSM), 96.0 (YOSE), 113.5 (ZION); camping stays 97.3, 143.8, 148.0, 101.5. Campgrounds with camping stays went from 20 to 22 (GRSM) and from 9 to 15 (YOSE) |
| `q02_otb_lead_times` | How far ahead do camping reservations anticipate a month's visits? | Histogram first, `CROSS JOIN` with a `VALUES` table of cut-offs; `LAG(..., 12)`; `CORR` | In-sample, against the usual calendar month, day-1 camping bookings correlate with visits at 0.49 (ZION), 0.48 (GRSM), 0.23 (GRCA), 0.15 (YOSE), 0.07 (YELL); for independent months, r below about 0.19 (0.30 for YELL's 43 months) cannot be told from 0. 30 days earlier, with 64-77% of the day-1 book in: 0.51, 0.44, 0.35, 0.15, and -0.57 in YELL, whose 43 months include the 2022 flood closure. Against the same month a year earlier, day 1: 0.10 (ZION), 0.32 (GRSM), 0.26 (GRCA), 0.03 (YOSE), -0.31 (YELL) |
| `q03_release_rush` | When are campsites booked, in Pacific time? | Role-playing `dim_date`; `convert_timezone` on `TIMESTAMP_NTZ`; `ROW_NUMBER`; exact `percentile()` | 29.6% of Yosemite's 863,542 timed camping reservations were made on the 15th at 07:00-07:59 PT (20.0% in the first 15 minutes, 2.0% in the next-busiest hour of the month). Those made in its 07:00 PT hour on any day book a median 131 days ahead, against 8 for the other hours |
| `q04_lead_time_percentiles` | How far ahead are campsites booked, and did it change after 2020? | Exact `percentile()` at five levels; drill-across as a completeness filter | Yosemite's median camping lead fell from 85 days (FY2019) to 14 (FY2024-FY2025), Yellowstone's from 121 (FY2022, March-September) to 14 (FY2025); GRCA (39-49) and GRSM (22-28) stayed put outside FY2020 |
| `q05_program_mix` | What is inside "all reservations"? | Drill-across through the conformed `dim_date`; `COUNT_IF` pivot; `ROW_NUMBER` over an aggregate | Zion's reservations rose 352.4% in FY2020 with shuttle tickets while visits fell 24.6%; Yosemite's fell 55.1% in FY2023 while visits rose 2.9%. Non-camping programs are 87.2% (ZION), 73.2% (YOSE) and 64.0% (GRSM) of FY2025 reservations |
| `q06_news_spike_bookings` | Are news spikes about a park followed by more bookings? | Park-day drill-across of four facts; trailing `AVG` and `STDDEV_SAMP` over `ROWS` frames; exact `percentile()` | In all 10 park x response rows, the share of spikes followed by more orders differs from ordinary days by -1.64 to +1.26 standard errors (one standard error is 5.7 to 8.7 points). Spike days have more negative tone in all five parks. News is the URL-rule count, below the precision bar |
| `q07_signal_comparison` | Once seasonality is removed, which signal moves with visits, and how much does news add? | Days rolled up to months; calendar-month deviations; `CORR`; `REGR_SLOPE` and `REGR_INTERCEPT` as window functions | Day-1 bookings explain in-sample 24% (ZION) and 23% (GRSM) of the deseasonalized variation in visits (5% GRCA, 2% YOSE, 0.4% YELL). Last month's news correlates at -0.42 to -0.03 and adds at most 1.5 points of R^2 to bookings outside YELL |
| `q08_holiday_night_occupancy` (spare) | Do weekends and holiday weekends fill the campgrounds? | `LEAD` over `dim_date`; a per-park-month baseline joined back; ratio of sums | In June-August, Fri/Sat camping site-nights at YOSE and ZION are 0.99x and 1.01x the ordinary Sun-Thu night of the same month; at GRSM 1.31x |

Together they close the loop. In-sample, camping on the books at day 1 moves with deseasonalized visits in ZION
(r = 0.49) and GRSM (0.48), weakly in GRCA (0.23), and in YOSE (0.15) and YELL (0.07) no more than noise allows
(q02, q07). Thirty days earlier the correlations are about the same in ZION (0.51), GRSM (0.44) and YOSE (0.15),
higher in GRCA (0.35) and negative in YELL (-0.57; its 43 months include the 2022 flood closure) (q02). Against the
same month a year earlier ZION's falls to 0.10, so much of its signal is a level that changed over several years.
Held out, in A2, reservations lowered the error in GRCA, YOSE (by 0.13 MAPE points, fragile) and ZION, but not in
GRSM or YELL. The detail shows the monthly release rush, lead times that moved and an all-program count driven by program
launches (q03, q04, q05). News coverage, as measured by the URL rule (below the 0.90 precision bar), adds little
(q06, q07), as the descriptive news forecast test found. These are correlations, not causes.

How it was tested, on 2026-12-01 and 2026-12-02:
- On Databricks on 2026-12-02, from commit a4c66ef, every check of `11_queries` passed and it exported the eight
  CSV files and `queries.zip`; its 7 cells equal the committed notebook. `tests/check_queries.py compare
  --results queries.zip` printed `RESULT: the 8 query results match the recomputation`: 243 rows, and the
  largest relative difference of a double was 0.
- `tests/check_queries.py expect` recomputed the eight results at full scale. They equal, in every cell, a DuckDB
  run of the unchanged query text on a full-scale stand-in of the star made while the queries were designed (the
  stand-in and its scripts are scratch work, not in the repository). `tests/check_queries.py extras` prints the
  two sets of figures that `docs/queries.md` cites outside the queries (camping stays at the FY2019 campgrounds; YELL
  without its 2022 flood months).
- On 2026-12-02 one local PySpark run of 09, 10 and 11 on the sample passed: every gate of 09 and 10, every check of
  11, and the export. `check_queries.py compare --sample-dir` matched all 8 results, for the CSV folder and for
  `queries.zip`. A scratch step between 10 and 11 (not in the repository) cached the 13 star views and wrote them as
  CSV files; 11 run alone on those files exported byte-identical results. The sample has synthetic visits. Two
  earlier attempts did not finish (a config read in 11, since fixed; the local Spark JVM exiting during 10), and the
  three-notebook command under [How to run](run_and_test.md#how-to-run), without the scratch step, has not completed a run. Details in
  [`docs/queries.md`](queries.md#what-has-run-locally).

### Databricks Job
`databricks.yml`, a Declarative Automation Bundle (formerly Databricks Asset Bundle), and
`databricks/jobs/nps_pipeline.job.yml` define one job,
`nps_tourism_pipeline`, that runs the pipeline from the landing files to the query results as one run, on
serverless compute. It is deployed from the Databricks web UI (see [How to run](run_and_test.md#how-to-run)); nothing is installed
locally. It ran on Databricks on 2026-12-02, and all 10 tasks succeeded.

```mermaid
flowchart LR
  setup["setup<br/>00_setup"] --> bronze["bronze<br/>01_bronze"] --> silver["silver<br/>02_silver"] --> gold["gold<br/>03_gold"]
  gold --> export_gold["export_gold<br/>04_export_gold"]
  gold --> reservations["reservations<br/>05_reservations"]
  gold --> gdelt_news["gdelt_news<br/>07_gdelt_news"]
  reservations --> star_schema["star_schema<br/>09_star_schema"]
  gdelt_news --> star_schema
  star_schema --> detail_star["detail_star<br/>10_detail_star"] --> queries["queries<br/>11_queries"]
```

| Task | Waits for | Why: what it reads | Gates that fail it |
| --- | --- | --- | --- |
| `setup` (00) | - | `data/landing/` of the Git folder | The Git folder root must be found |
| `bronze` (01) | setup | the landing Volume | Only `pull_date=` folders in each source folder; FAILFAST reads |
| `silver` (02) | bronze | `bronze_*` | Unique keys in every Silver table; five parks; every park in every month from 2015-01; holidays for every year; a weather row for every park-month |
| `gold` (03) | silver | `silver_park_month` | Unique keys and the rows of `silver_park_month`; `share_of_year` adds up to 1 in every park-year; each December's 12-month total equals its year |
| `export_gold` (04) | gold | `gold_park_month` | The CSV read back |
| `reservations` (05) | gold | the private pull in `landing/ridb_reservations/`, `gold_park_month` | 20 gates: the manifest, Silver against the newest snapshot, Gold 1:1 with `gold_park_month`, the CSV read-backs |
| `gdelt_news` (07) | gold | the GDELT exports in the landing Volume, `gold_park_month` | 41 gates: Bronze against the files, Silver keys, audit against days, the URL rule in Python and Spark, Gold, the CSV read-backs |
| `star_schema` (09) | reservations, gdelt_news | the four Gold tables of 03, 05 and 07 | Gates 1-7 before any table is replaced, then the publish and constraint read-backs |
| `detail_star` (10) | star_schema | the tables of 09; `silver_holidays`, `silver_reservations`, `silver_gdelt_*` | Gates 1-6 and the reconciliation gates R1-R10 before publishing; 09 drops the foreign keys of 10, so 10 always runs after 09 |
| `queries` (11) | detail_star | the 13 star tables, `databricks/queries/` | One statement on star tables only per file; at most 200 rows and no row-level column per result; the CSV and zip read-backs |

- Every gate raises an error: a Python `assert`, a SQL `assert_true(...)`, or in 00 a `FileNotFoundError` when the
  Git folder root is not found. A task starts only when every task it waits for has succeeded (`run_if` is left at
  its default, all succeeded). Databricks marks the tasks after a failed one Upstream failed, and decides the run's
  result from its leaf tasks, here `export_gold` and `queries`: if one of them did not succeed, the run is Failed.
  Repair run reruns the failed task and the tasks after it.
- Every task has `max_retries: 0` and `disable_auto_optimization: true`: a gate that fails on bad data fails again on
  a retry, and on serverless, auto-optimization could otherwise retry a failed task. Each task may run 1 hour, the
  run 3 hours. One run at a time (`max_concurrent_runs: 1`), with queueing. A failed run sends an email to the user
  who deployed the job; the address is filled in at deploy time and is not in the files.
- No schedule: the inputs change only when a commit is pulled into the Git folder or a new private pull is
  uploaded, and Free Edition shuts compute down for the rest of the day once its daily quota is used.
- At most 3 tasks run at the same time (04, 05 and 07 after 03); Free Edition allows 5 concurrent job tasks per
  account.
- Left out: `06_forecast_test` and `08_news_test`, the pre-registered tests that ran once (a rerun would overwrite
  their committed results); `12_dashboard_check`, the dashboard dataset check, run by hand after `11_queries`; and
  the ingest scripts, which run on the laptop (MySQL is local, and serverless compute
  on Free Edition reaches only a limited set of trusted domains). 05 reads the private pull that was uploaded by
  hand; the job does not refresh it.
- Deployed from the workspace in development mode, the job runs the notebooks of the Git folder in place: a Pull
  changes what the next run runs. Do not Pull while a run or a repair is in progress.
- In a job task on serverless, the working directory is not guaranteed (Databricks documents this), so 00, 07, 11 and
  the report find the Git folder root from the working directory, the notebook's own path or `sys.path`, and their
  errors name no absolute path.
- Personal identifiers: the job is named `[dev <short user name>] nps_tourism_pipeline` in the workspace, and run pages
  show the user. Screenshots for the repository or the slides must leave both out. The bundle files hold no user
  name, workspace address or path.
- `databricks/jobs/job_run_report.py`, run by hand after a run, writes a report of that run (each task's result and
  times, the run's result, the most tasks at once and the Git folder commit) to `exports/job_runs/`, without user
  names, paths, links or error messages, so it can be committed to `docs/job_runs/`.

On Databricks:
- On 2026-12-02 the bundle was deployed from the workspace in development mode, and the job ran once: run
  142632243777053, a one-time run, from 20:21:57 to 20:37:29 UTC, 932 seconds from start to end, with no repairs.
  All 10 tasks succeeded, at most 3 at the same time; `10_detail_star` took longest (392 seconds). The report is
  [`docs/job_runs/run_142632243777053_r0.md`](job_runs/run_142632243777053_r0.md), with the same values in
  `run_142632243777053_r0.json`.
- The run used the notebooks of commit 7044e1a, the newest commit at the time. The report was written after a Pull
  to e305d3d and so names e305d3d. e305d3d changed the report notebook, its test and the README, and none of the 10
  task notebooks or the job definition.

How it was tested, on 2026-12-02, locally (not on Databricks):
- `tests/check_job_yaml.py` reads the bundle files without a workspace and checks the settings above, that every
  notebook path is a notebook of `databricks/notebooks`, that the graph has no cycle and keeps every pair of a
  notebook and the notebook whose tables it reads in order, and that every notebook is in the job or excluded. It
  plants seven faults (a cycle, an `@`, a missing edge, a retry, a wrong path, a schedule, a name prefix) and each
  one is caught.
- Both bundle files validate against the JSON schema of Databricks CLI release v1.29.0
  (`https://raw.githubusercontent.com/databricks/cli/v1.29.0/bundle/schema/jsonschema.json`) with `check-jsonschema`
  0.33.0 (`check-jsonschema --schemafile jsonschema.json databricks.yml databricks/jobs/nps_pipeline.job.yml`), and
  a misspelled task key fails it.
- `tests/check_job_report.py` runs the report notebook against a stand-in Jobs API built from `databricks-sdk`
  0.67.0 and 0.122.0 (serverless environments 5 and 6): a successful run, a failed run, a repaired run, a leak and a
  folder that is not a Git folder. User names, paths and the workspace address are in the stand-in answers; none
  reaches the written files. The stand-in answers like the workspace did on 2026-12-02: `get_status` reports the Git
  folder as a directory, and `repos.get` with its object id returns the branch and commit.
- `01_bronze`, `02_silver` and `03_gold` ran on local PySpark 4.3.0 with `tests/run_notebook_local.py` on the
  committed `data/landing`: every cell ran, and every gate of 02 and 03 passed. Four copies of 02 or 03, each with
  one planted fault (a year without holidays, a duplicate search-interest row, a month missing for one park,
  `share_of_year` times 1.01), each stopped at the gate for that rule, with its message. CI runs the first of these
  runs in the job `notebooks-01-03-local`.
- `tests/run_notebook_local.py` now also runs `.sql` notebooks and executes the queries of SQL cells, as Databricks
  does to display them. With these changes and the new root lookup, the CI run of `07_gdelt_news` passed locally,
  and `tests/check_gdelt_gold.py` matched both of its exports.

### Dashboard
`databricks/dashboard/nps_tourism.lvdash.json` is an AI/BI dashboard kept as code. `src/dashboard_build.py`
(standard library only) writes the file from its sources, so it is not edited by hand: the seven SQL files of
`databricks/dashboard/datasets/` and the query files q02, q03 and q07, as `11_queries` runs them. The answer comes
first. Each page opens with a header and ends with the data sources; chart descriptions are one line, and the caveats
are in a card beside the chart or in notes under it.

| Page | Widgets | Datasets |
| --- | --- | --- |
| 1 Answer | The question and the answer in one line; counters of the parks where reservations (3 of 5) and news (2 of 5) lowered the held-out forecast error; the MAPE points each signal saved per park over the 21 held-out months, with a card on how to read them; five conclusions with their numbers | `forecast_tests` |
| 2 In-sample: bookings, news and visits | NPS visits per park and month, with lines at the 2020 closure window and at the start of A2's held-out months; the Q02 correlations by days before day 1; r of day-1 bookings and of last month's news per park; the Q07 table and its notes | `park_month`, `q02_otb_lead_times`, `q07_signal_comparison` |
| 3 The 07:00 release rush | A Park filter; timed camping reservations by Pacific hour of the order, stacked by park; the Q03 table | `hour_of_day_pt`, `q03_release_rush` |
| 4 Lakehouse: scale and grain | The pipeline and the GDELT scan; counters of TB scanned (decompressed) and downloaded, GKG files, GKG records, park news matches and reservations; the 13 star tables and their rows; one total at the transaction, day and month grain; camping site-nights per park and night, FY2021-FY2025, with a line at YELL's peak | `heft`, `star_tables`, `grain_ladder`, `site_nights_daily` |

- Nine datasets read the star tables by their full names and return an aggregate. `forecast_tests` reads the
  per-park summaries that the run-once tests 06 and 08 wrote, `a2_forecast_summary` and `news_forecast_summary`: one
  row per park and signal, 10 rows. Dashboard viewers can read every row of a dataset, shown or not, so
  `fact_reservation` is read only through `COUNT` and `GROUP BY`. The largest result is `site_nights_daily`, 9,130
  park-days; notebook 12 and `compare` check each result's row count against the range declared in
  `dashboard_build.py` (at most 9,130 rows).
- `hour_of_day_pt` counts timed camping reservations per park and Pacific hour of the order with the joins of q03,
  so its park totals and its busiest hour equal those of q03. Its smallest count must be at least 10.
- The file holds no workspace address, user name, dashboard id or warehouse id; the query names of the Park filter
  are built from MD5 hashes of fixed text. `validate()` in `src/dashboard_build.py` rejects e-mail addresses,
  workspace paths and hosts, a `warehouse_id` key, numbers of 13 or more digits and hex strings of 16 or more
  characters other than those MD5 names. It also checks the structure: every dataset is its source file; each
  widget other than a text box has at least one query and the type, spec version and query form of a widget of an
  official example dashboard; no field name repeats within a query; every field an encoding names is in its own
  query; event lines are labelled vertical lines at a day, on line charts only, as in the Databricks AI/BI demos
  (dbdemos); the widgets fit a 6-column grid without overlaps; and the Park filter on page 3 binds exactly its two
  datasets. In the examples, colour mappings appear only on bar charts; the colour by park is also set here on the
  line and scatter charts.
- `databricks/notebooks/12_dashboard_check.py`, run by hand after `11_queries`, builds the dashboard from the Git
  folder, runs the ten datasets and compares every result with the committed files (`src/dashboard_results.py`):
  `fact_park_day.csv`, `a2_inputs_park_month.csv`, the results of q02, q03 and q07, the primary rows of
  `a2_forecast_summary.csv` and `news_forecast_summary.csv`, and the totals of `10_detail_star`. A difference stops
  it before anything is written. Then it writes the ten CSV files and `dashboard.zip` to `exports/dashboard/`;
  `tests/check_dashboard.py compare --results <zip>` repeats the comparison on the laptop. Last, if the committed
  `.lvdash.json` can be read as a file, it must equal the build.

On Databricks:
- On 2026-12-03, from commit 50c83f3, `12_dashboard_check` ran the ten datasets and every check passed. On the
  laptop, `compare --results` on the downloaded `dashboard.zip` printed `RESULT: the 10 dataset results match`. The
  ten CSV files are in [`docs/star_runs/dashboard/`](star_runs/dashboard/).

How it was tested locally, on 2026-12-03:
- `python src/dashboard_build.py --check` rebuilds the file and finds it equal to the committed one.
- `tests/check_dashboard.py structure` runs `validate()` and, with sqlglot, checks each dataset: one `SELECT`
  statement; only star tables or the two forecast test summaries named in full, or CTEs; no row-level result of
  `fact_reservation`; no row-level column; no outer `SELECT *`; the output columns declared in `dashboard_build.py`.
  A row-level result is found through CTEs, subqueries and `LATERAL`, window functions, aggregates that return the
  values (`COLLECT_LIST`, `APPROX_TOP_K`), per-row functions (`ROW_NUMBER`, `uuid()`), and a `GROUP BY` on a
  row-level column, also when the `GROUP BY` names it by position, `ALL` or an alias, or when a CTE passed it on
  under a new name or through `CAST`. The check reads the SQL text; other expressions of a row-level column, such as
  `FLOOR(lead_days / 30)`, count as derived values, and the row bounds of notebook 12 check the size of each result
  on the data. It plants 73 faults, and each one is caught; 11 aggregate forms (`GROUP BY 1`, `ROLLUP`,
  `GROUPING SETS`, a window over an aggregate, `COUNT(*) FILTER`, `WITHIN GROUP`, `SELECT DISTINCT`, a counting
  `LATERAL` and others) pass.
- `tests/check_dashboard.py compare --selftest` builds the ten results that the committed files imply and checks
  that they pass the comparison; it plants 17 faults (a total off by one, a missing park-day, a small hour count, a
  NULL, a missing park, a held-out MAPE off, a park counted as lowered and others), and each one is caught. It then
  runs notebook 12 on a stand-in for Spark that returns those results: the notebook writes the ten files and the
  zip, the zip passes, and with a wrong total it stops before writing anything.

### Demo page

[https://vacucity.github.io/Tourism/](https://vacucity.github.io/Tourism/) is a static page for viewers without a Databricks account. `src/demo_build.py` (standard
library only) writes it, as `docs/index.html`, from committed files: eight of the ten dataset CSV files of the
dashboard in [`star_runs/dashboard/`](star_runs/dashboard/) (all but `grain_ladder` and `site_nights_daily`), the Job's run report
[`job_runs/run_142632243777053_r0.json`](job_runs/run_142632243777053_r0.json), the park names and coordinates of `src/ingest/parks.py`, facts and numbers that the
README states, and the answer sentence and notes of `src/dashboard_build.py`. Before writing, it checks that the data
are complete, that 3 of 5 parks (bookings) and 2 of 5 (news) lowered the held-out error over 21 months, as the
answer says, that all 10 Job tasks succeeded, and that the README still states the facts its captions and pipeline
diagram rely on (only ZION's effect is more than twice its standard error; P = 0.5022; MySQL as the OLTP system of
record; the forecast tests 06 and 08 on the Gold tables; the eight analytic queries; and, each on its own line, the
six edges of the architecture diagram that the pipeline diagram draws: GD --> ST, S --> ST, GD --> T, ST --> Q,
ST --> D and T --> D). The diagram takes the RIDB rows, the scan hours and the dashboard pages from the one README
sentence that states each. In the browser, Plotly.js 2.35.2 draws the charts and Leaflet 1.9.4 the map,
both from jsDelivr with subresource integrity; the map tiles come from OpenStreetMap. A park picked with the
buttons or on the map sets its monthly visits, the order hours of its timed camping reservations and its in-sample
correlations. The lakehouse section draws the pipeline as an SVG diagram, in a wide and a narrow version, the Job
run as a timeline of its 10 tasks, and the rows of the 13 star tables on a log scale. Every chart has a table of its
numbers. CI runs `src/demo_build.py --check`.

### Snowflake star schema (history)
The star schema was first built in Snowflake. After the Snowflake trial expired, the star schema moved to
Databricks; the scripts stay in `snowflake/` for reference. `01`–`05` were run in Snowflake in November and passed.
`06_load_news.sql` and `07_checks_news.sql` were written and emulated in DuckDB, but never run in Snowflake.
- `snowflake/01_setup.sql` creates warehouse `CLASS_WH`, database `NPS_TOURISM`, schemas `STAGING` and `DW`, a CSV
  file format and a stage.
- `snowflake/02_load_star.sql` copies the Gold CSV into staging and MERGEs it into the star. Rerunning it with the
  same file inserts and updates 0 rows.
  - `DIM_PARK` has 5 rows. `DIM_MONTH` has 132, with the calendar columns (days, weekend days, holidays).
  - `FACT_PARK_MONTH` has 660 rows, one per park and month: five visit measures, search interest, five weather
    measures and a backup-station flag.
- `snowflake/03_checks.sql` is read-only. It runs 11 PASS/FAIL checks, a column-by-column comparison with staging,
  and two business queries.
- `snowflake/04_load_reservations.sql` loads `gold_park_month_reservations.csv` into a second fact,
  `FACT_PARK_MONTH_RESERVATIONS`, at the same park x month grain. `05_checks_reservations.sql` is read-only: 11
  PASS/FAIL checks, a column-by-column comparison with staging, totals, and a query across the two facts.
- `snowflake/06_load_news.sql` loads `gold_month_gkg.csv` and `gold_park_month_news.csv` (exported by
  `07_gdelt_news`) into two more facts. `07_checks_news.sql` is read-only: 24 PASS/FAIL checks, a column-by-column
  comparison with staging for both facts, totals against the CSVs, and two business queries. Both were emulated in
  DuckDB and never run in Snowflake.
  - `FACT_MONTH_GKG` has one row per month: GKG files listed and scanned, 15-minute slots, coverage and records, the
    denominator of the news shares.
  - `FACT_PARK_MONTH_NEWS` has one row per park and month: all matches, URL-rule matches, and both per million GKG
    records of the month. The shares sum over parks within one month only. Over several months, divide the summed
    count by the `records` of `FACT_MONTH_GKG` summed over the months once, not once per park.

The model, the differences between the Databricks and Snowflake builds, and how a dashboard should aggregate each
measure are in [`docs/star_schema.md`](star_schema.md).

## Timeline

The final deadline is December 11, 2026.

| Week | Work |
| --- | --- |
| Nov 16–22 | Done: the URL rule applied to the matched URLs without a rescan, and a fresh sample labelled to check its precision (A1 part 2, not met). GDELT Bronze, Silver and Gold tables built: news per park-month |
| Nov 23–29 | Done: news coverage, as a share of all GKG records per month, joined the forecast comparison (descriptive, 2 of 5 parks). News fact scripts written for Snowflake (`06_load_news.sql`, `07_checks_news.sql`) and emulated in DuckDB, never run in Snowflake. The Snowflake trial expired, so the star schema moved to Databricks: `09_star_schema` added |
| Nov 30–Dec 6 | Done on Dec 1: `09_star_schema`, then `10_detail_star`, ran on Databricks with every gate passing, and `fact_park_day.csv` matches `tests/check_detail_star.py compare-export`. Eight analytic queries on the star written (`databricks/queries/`, `11_queries`) and checked locally: recomputed at full scale by `tests/check_queries.py`, and, on Dec 2, run on local PySpark on a sample. On Dec 2 `11_queries` ran on Databricks, and its `queries.zip` matches `check_queries.py compare`; the result CSVs are in `docs/star_runs/queries/`. On Dec 2 the Job was defined as a bundle (`databricks.yml`, 10 tasks), with gates added to 02 and 03, checked offline, deployed and run once on Databricks: all 10 tasks succeeded, and the run report is in `docs/job_runs/`. The dashboard was written as code on Dec 2 and checked offline (`databricks/dashboard/`, `12_dashboard_check`, `tests/check_dashboard.py`). On Dec 3 it was redesigned with the answer first and the held-out results of both forecast tests, and `12_dashboard_check` ran its ten datasets on Databricks; every result equals the committed files. On Dec 3 the demo page was added: `src/demo_build.py` writes `docs/index.html` from the committed dataset CSV files, and CI checks it |
| Dec 7–11 | The final report and presentation |
