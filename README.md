# Demo Video

https://github.com/user-attachments/assets/e5805961-a10a-4992-a7e9-9b7b23f516aa


# National Park Demand Signals and a Cloud Lakehouse

<div align="center">

![Python](https://img.shields.io/badge/Python_3.12-3776AB?style=for-the-badge&logo=python&logoColor=white)
![pandas](https://img.shields.io/badge/pandas-150458?style=for-the-badge&logo=pandas&logoColor=white)
![SQLAlchemy](https://img.shields.io/badge/SQLAlchemy-D71F00?style=for-the-badge&logo=sqlalchemy&logoColor=white)
![MySQL](https://img.shields.io/badge/MySQL-4479A1?style=for-the-badge&logo=mysql&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache_Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-29B5E8?style=for-the-badge&logo=snowflake&logoColor=white)
![GitHub Actions](https://img.shields.io/badge/GitHub_Actions-2088FF?style=for-the-badge&logo=githubactions&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white)
![Claude + MCP](https://img.shields.io/badge/Claude_+_MCP-D97757?style=for-the-badge&logo=claude&logoColor=white)
![Plotly](https://img.shields.io/badge/Plotly.js-3F4F75?style=for-the-badge&logo=plotly&logoColor=white)
![Leaflet](https://img.shields.io/badge/Leaflet-199900?style=for-the-badge&logo=leaflet&logoColor=white)

[![CI](https://github.com/vacucity/Tourism/actions/workflows/ci.yml/badge.svg)](https://github.com/vacucity/Tourism/actions/workflows/ci.yml)

**[Demo page, no login: https://vacucity.github.io/Tourism/](https://vacucity.github.io/Tourism/)**

**7,586,234 Recreation.gov reservations and 636,731 park news matches from a full scan of the GDELT news archive
(9.06 TB decompressed), set against 11 years of monthly visits to five National Parks.**

Held out over 21 months, camping reservations on the books at day 1 lowered the forecast error in 3 of 5 parks, the
minimum the proposal set; news coverage of the month before lowered it in 2 of 5, a descriptive result.

</div>

---

**Contents:** [Overview](#project-overview) | [Key findings](#key-findings) | [Data](#data) |
[Architecture](#architecture) | [Data model](#data-model) | [Analytics](#analytics) | [Week 8 tests](#week-8-tests) |
[Conclusions](#findings-and-conclusions) | [Deployment](#deployment) | [Getting started](#getting-started) |
[Testing and CI](#testing-and-ci) | [Project structure](#project-structure) | [Status](#status)

## Project overview

**Problem.** Park managers need staffing and shuttle plans, and businesses near the parks need capacity plans. The National
Park Service (NPS) counts the visits they plan for as one total per park and month, known only after the month. This project asks whether two signals known when a month starts help explain or anticipate that month's
visits to Yellowstone (YELL), Yosemite (YOSE), Grand Canyon (GRCA), Zion (ZION) and Great Smoky Mountains (GRSM):
- **Reservations:** the camping reservations on the books at 00:00 UTC on day 1 of the month, from Recreation.gov.
- **News:** the park's news coverage in the month before, from the GDELT Project.

Each signal is tested against a seasonality-only forecast of NPS recreation visits for 2015–2025, 5 parks × 132
months = 660 park-months, in tests whose rules were committed before they ran. The plan is in
[`docs/Project_proposal.pdf`](docs/Project_proposal.pdf).

**Solution.** An end-to-end pipeline, from a MySQL system of record and a full scan of a news archive into a
Databricks lakehouse, that integrates:
- 7,586,234 Recreation.gov reservations in the five parks, FY2015–FY2025, from 66,730,835 rows of 11 yearly files;
- 636,731 park news matches from 735,225,688 GDELT 2.0 GKG records: 403,565 files, 9.06 TB decompressed;
- NPS recreation visits for 660 park-months, 329,066,884 visits;
- NOAA weather (1,345 station-months), OPM federal holidays (172 rows) and Google Trends (132 months).

It ends in two stars of 13 tables, eight analytic queries, two pre-registered forecast tests and an AI/BI dashboard.
A Databricks Job runs the lakehouse, from the landing files to the query results, as one run. Outside Databricks, a
public demo page shows the results, and an MCP server lets Claude query them with read-only SQL.

## Key findings

<table>
<tr>
<td width="33%" align="center" valign="top">
<h3>3 of 5 parks</h3>
<b>Reservations</b> on the books at day 1 lowered the held-out forecast error (MAPE):<br/>
ZION 12.40 → 10.12<br/>
GRCA 16.39 → 15.89<br/>
YOSE 8.19 → 8.06<br/>
but not in GRSM or YELL.<br/><br/>
Of the three, only ZION's effect is more than twice its standard error.<br/><br/>
<a href="docs/week8/a2_part2_result.md">A2 result</a>
</td>
<td width="33%" align="center" valign="top">
<h3>29.6% in one hour</h3>
of Yosemite's 863,542 timed camping reservations (FY2018–FY2025) were made on the 15th at 07:00–07:59 Pacific
time.<br/><br/>
Those made in its 07:00 hour, on any day, book a median 131 days ahead; those made in the other hours, 8.<br/><br/>
<a href="docs/star_runs/queries/q03_release_rush.csv">Q03 result</a>
</td>
<td width="33%" align="center" valign="top">
<h3>2 of 5 parks</h3>
<b>News</b> coverage of the month before lowered the error in YOSE (8.19 → 8.08) and ZION (12.40 → 12.31); 3 were
needed.<br/><br/>
Descriptive, and marked below the precision bar: the news matching rule's precision is P = 0.5022, against 0.90.<br/><br/>
<a href="docs/week8/news_test_result.md">News test result</a>
</td>
</tr>
</table>

These are correlations, not causes. The full answer and its limits are in
[Findings and conclusions](#findings-and-conclusions).


## Data

| Dataset | Dates | Size | Grain and key fields | In this repo | Rights |
| --- | --- | --- | --- | --- | --- |
| [NPS visitor use statistics](https://irma.nps.gov/Stats/) | 2015-01 to 2025-12 | 660 park-months, 329,066,884 recreation visits | Park x month: `UnitCode`, `Year`, `Month`, `RecreationVisitors` | `data/landing/nps_visitation/` | Public domain |
| [NOAA Global Summary of the Month](https://www.ncei.noaa.gov/support/access-data-service-api-user-documentation) | 2015-01 to 2026-10 | 1,345 station-months from 10 stations, two per park | Station x month: `STATION`, `DATE`, `TAVG`, `TMAX`, `TMIN`, `PRCP`, `SNOW` | `data/landing/noaa_weather/` | Public domain |
| [OPM federal holidays](https://www.opm.gov/policy-data-oversight/pay-leave/federal-holidays/) | 2015 to 2030 | 172 rows | One row per holiday: `schedule_year`, `date_text`, `holiday_name` | `data/landing/federal_holidays/` | Public domain |
| Google Trends, through `pytrends` | 2015-01 to 2025-12 | 132 months x 5 park topics | Month: `date`, one US search-interest index per park, relative within each park | `data/landing/google_trends/` | Google Terms of Service; cite Google Trends ([help page](https://support.google.com/trends/answer/4365538)) |
| [GDELT 2.0 Global Knowledge Graph](https://www.gdeltproject.org/) | 2015-02-18 to 2026-11-08 | 403,694 files listed, one per 15 minutes: 2.89 TB zipped, 9.06 TB decompressed, 735,225,688 records; 636,731 park matches kept | Kept: one row per (record, URL, park) match, with `record_id`, `file_ts` (UTC), `park_code`, `matched_fields`, `source`, `url`, `tone`, `themes`; the records read per day and per file | `data/landing/gdelt_*` | Free for any use with citation |
| [Recreation.gov reservations (RIDB)](https://ridb.recreation.gov/download) | FY2015 to FY2025 | 11 yearly files, 66,730,835 rows; 7,586,234 reservations and 7,243,035 orders in the five parks | One row per reservation: reservation id, order number and time, facility and product, inventory type, stay start and end dates, people and amounts; two file layouts, merged by the loader | Aggregates only, in `docs/week8/` | RIDB API Access Agreement; aggregates only |

GDELT is the dataset of the course's 5 TB rule: a new GKG file every 15 minutes since February 2015, 9.06 TB
decompressed, more than a laptop can store, so the scan keeps only the matches and the counts. The RIDB files are a
booking system's history at the grain of one reservation, for fiscal years 2015 to 2025 (October 2014 to
September 2025); loaded into MySQL, they are the OLTP side. The NPS, NOAA, OPM and Google Trends feeds are small: the outcome and its context.

Row-level reservations never enter git. They stay in MySQL, in the git-ignored `data/work/`, in the Databricks
landing Volume and in the Bronze and Silver reservation tables; `10_detail_star` adds `fact_reservation`, one row per
reservation with a stay start date, which stays in the workspace and is never exported. Only aggregates are
committed: counts per park-month, park-day, campground-month and (fiscal year, park), NPS visits, model coefficients,
forecasts, errors and check outputs.

### What the data showed first

What the raw data shows, and how the pipeline handles each point. Two of the choices, the seasonal-only baseline and
training without the 2020 closures, were already in the proposal. The seasonal shares are the mean share of a park's
yearly visits in each calendar month, 2015–2025 without 2020, from
[`park_month.csv`](docs/star_runs/dashboard/park_month.csv).

| | What the data shows | How the pipeline handles it |
| --- | --- | --- |
| Seasonality | YELL gets 22.0% of its year's visits in July and 0.5% in November; the other four parks peak at 12–14% in June or July | Every signal is tested against a seasonal-only forecast, as set in the proposal, and Q07 removes each park's calendar-month mean |
| Missing | GDELT: 128 listed files are not on the server and 1 fails its MD5 check. Besides 2015-01 and 2015-02 (before and at the archive's start on 2015-02-18), 10 months have under 95% coverage; the lowest is 2025-06 at 45.5%, in the outage of 2025-06-15 to 2025-07-01 | News enters as a share of the month's GKG records, not as a raw count |
| Missing | 48,477 reservations of FY2015–FY2017 have no stay start date, and the files before FY2018 have no order time of day | `fact_reservation` holds the 7,537,757 with a start date; Q03 covers FY2018–FY2025 |
| Missing | Bookings on the books at day 1 are complete only 12 months after a park's first camping order in the files: from 2015-10, in YELL only from 2022-03 (43 months to 2025-09) | `otb_complete` flag (523 of 660 park-months); the bookings term uses complete months only |
| Outlier | The 2020 closures: 4 park-months with 0 visits (2020-04 in GRCA, YELL and YOSE; 2020-05 in YOSE) | 2020-03 to 2020-12 left out of model training: the proposal's "training without the 2020 closures", fixed as these months in [`a2_part2_spec.md`](docs/week8/a2_part2_spec.md); all 4 zero months fall inside |
| Outlier | YELL's June 2022 flood: visits from June to September 2022 were 17–38% below their 2015–2019 average for the month | Kept; A2's check S3 trains without 2022-06 to 2022-10, and `tests/check_queries.py extras` (not one of the queries) recomputes Q02 and Q07 for YELL without them |
| Surprise | Programs start and stop: Zion's shuttle tickets ran only 2020-07 to 2021-06. In Q05, Zion's FY2020 reservations rose 352.4% while its visits fell 24.6%, and Yosemite's ticketed entry fell from 316,741 reservations in FY2022 to 9,097 in FY2023 | The signal counts camping only, which runs through FY2015–FY2025 in GRCA, GRSM, YOSE and ZION |
| Surprise | 34 of 100 full-name matches (one test week, January 2025) are about the park; the others are syndicated stories, travel lists and the TV series *Yellowstone*. The bare word "Zion" was about the park in 5 of 25 records | Full park names only; the news signal needs the park's name in the URL path. A fresh pre-registered sample still gave P = 0.5022 against the 0.90 bar |
| Surprise | Yosemite: 36.97% of timed camping reservations (FY2018–FY2025) were made in the 07:00 Pacific hour, 29.60% on the 15th alone | `fact_reservation` keeps each order's 15-minute slot, so Q03 can measure it |


## Architecture

```mermaid
flowchart LR
  subgraph laptop["On the laptop"]
    F["NPS, NOAA, OPM,<br/>Google Trends feeds"]
    G["GDELT 2.0 GKG scan<br/>9.06 TB read,<br/>raw files discarded"]
    R["Recreation.gov files<br/>FY2015-FY2025"] --> M[("MySQL 3NF<br/>OLTP system of record")]
  end
  subgraph cloud["Databricks"]
    V[("Landing Volume")] --> B["Bronze"] --> S["Silver"] --> GD["Gold"]
    GD --> ST["Monthly star and<br/>detail star: 13 tables"]
    S --> ST
    GD --> T["Forecast tests"]
    ST --> Q["8 queries"]
    ST --> D["AI/BI dashboard"]
    T --> D
  end
  F -->|files| V
  G -->|matches and counts| V
  M -->|watermarked extract| V
  GD -.->|November 2026| SF["Snowflake star<br/>(trial expired)"]
  cloud -.->|exported CSV files| C["Claude over MCP<br/>read-only SQL"]
```

Every source enters Spark through one landing Volume, and MySQL is a source system in front of it. The GDELT scan
and MySQL run on the laptop: the raw archive is too large to keep, so the scan discards each file after matching it;
MySQL is local; and serverless compute on Databricks Free Edition reaches only a limited set of trusted domains. The
detailed diagram, with the laptop scripts and the notebook numbers on its arrows, is under
[Architecture as built](docs/pipeline.md#architecture-as-built).

### Tech stack

| Layer | Tools | Where |
| --- | --- | --- |
| Ingest | Python 3.12, requests, Beautiful Soup, pytrends | `src/ingest/` |
| GDELT scan | Python threads, zipfile, hashlib and SQLite | `src/ingest/gdelt_gkg.py` |
| OLTP | MySQL (InnoDB, third normal form), SQLAlchemy, PyMySQL, pandas | `mysql/`, `src/load_mysql.py` |
| Extract | SQLAlchemy, PyArrow (Parquet) | `src/extract_reservations.py` |
| Lakehouse | Databricks Free Edition: Apache Spark (PySpark, Spark SQL), Unity Catalog, Volumes | `databricks/notebooks/` |
| Orchestration | Databricks Job, deployed as a bundle | `databricks.yml`, `databricks/jobs/` |
| Analysis | Spark SQL queries; forecast tests in pandas and NumPy | `databricks/queries/`, `src/a2_forecast.py`, `src/news_forecast.py` |
| Dashboard | Databricks AI/BI, written as code | `databricks/dashboard/`, `src/dashboard_build.py` |
| Demo page | Plotly.js, Leaflet with OpenStreetMap tiles, GitHub Pages | `src/demo_build.py`, `docs/index.html` |
| Claude + MCP | An MCP server (Python MCP SDK) with read-only DuckDB SQL over the committed CSV files | `src/mcp_server.py`, `.mcp.json` |
| Container | Docker: the image of the MCP server; CI builds it and runs the client check on it | `Dockerfile` |
| Earlier warehouse | Snowflake (history: the trial expired) | `snowflake/` |
| Tests and CI | GitHub Actions, local PySpark runs, DuckDB, sqlglot | `.github/workflows/ci.yml`, `tests/` |


### Data flow

1. **Ingest** (laptop, `src/ingest/`): NPS visits, NOAA weather, OPM holidays and Google Trends land as files in
   `data/landing/`.
2. **Scan** (laptop, `src/ingest/gdelt_gkg.py`): the 15-minute GDELT 2.0 GKG files listed from 2015-02-18 to
   2026-11-08 are downloaded, checked against their MD5, matched against the five park names and discarded. Of
   403,694 listed files, 403,565 passed; 128 are missing on the server and 1 fails its MD5 check. The files that
   passed hold 735,225,688 records, 9.06 TB decompressed, and 636,731 matches. The first pass took 24.5 hours with
   6 workers on one laptop, 32.7 MB/s on average. Matching is a plain lowercase search, about 25 times faster than a
   case-insensitive regex.
3. **Replay** (laptop, `src/load_mysql.py`): the Recreation.gov files FY2015–FY2025 are replayed into a MySQL
   database in third normal form, the OLTP side: 7,586,234 reservations, reconciled with the files in all 55
   (fiscal year, park) rows.
4. **Extract** (`src/extract_reservations.py`): one watermarked snapshot read writes the reservations as Parquet
   files with a manifest. `STRAIGHT_JOIN` reads `reservation` in key order, so MySQL does not sort a whole block
   before it sends the first row.
5. **Land** (Databricks): `00_setup` copies `data/landing/` into the landing Volume; the extract is uploaded there by
   hand.
6. **Refine** (notebooks 01–05 and 07): Bronze, Silver and Gold tables, with gates that stop a run on bad data. The
   two pre-registered forecast tests, 06 and 08, ran once on the Gold tables.
7. **Model** (notebooks 09 and 10): a monthly star and a detail star with atomic facts, 13 tables, among them
   `fact_reservation` with 7,537,757 rows.
8. **Query and show** (notebook 11 and the dashboard): eight analytic queries and an AI/BI dashboard of 4 pages.

The [Databricks Job](docs/pipeline.md#databricks-job) runs notebooks 00 to 05, 07 and 09 to 11 as one run of 10 tasks; the upload by
hand, the run-once tests 06 and 08 and the dashboard are not in it. It ran on 2026-12-02, and every task succeeded.

## Data model

Two stars in Unity Catalog, schema `workspace.nps_tourism`. The monthly star (`09_star_schema`) holds the outcome at
the grain the Park Service publishes, park x month. The detail star (`10_detail_star`) holds the reservations, the GDELT
scan and the federal holidays at their finest grain, and a park x day fact sits between the transactions and
the months. Gates check every table before it is
published; on Databricks they all passed on 2026-12-01.

| Table | Star | Grain | Rows |
| --- | --- | --- | --- |
| `dim_park` | monthly | park | 5 |
| `dim_month` | monthly | month, 2015-01 to 2025-12 | 132 |
| `fact_park_month` | monthly | park x month: visits, search interest, weather | 660 |
| `fact_park_month_reservations` | monthly | park x month: reservation counts | 660 |
| `fact_month_gkg` | monthly | month: GKG files and records, the denominator of the news shares | 132 |
| `fact_park_month_news` | monthly | park x month: news matches and shares | 660 |
| `dim_date` | detail | day, 2014-01-01 to 2026-12-31, with the federal holidays | 4,748 |
| `dim_time_of_day` | detail | 15-minute UTC slot | 96 |
| `dim_facility` | detail | Recreation.gov facility | 90 |
| **`fact_reservation`** | detail | **one reservation with a stay start date** | **7,537,757** |
| **`fact_news_match`** | detail | **(GKG record, URL, park)** | **636,731** |
| **`fact_gkg_file`** | detail | **15-minute GKG file** | **403,694** |
| `fact_park_day` | detail | park x day | 20,090 |

```mermaid
erDiagram
    dim_park ||--o{ fact_park_month : "park_key"
    dim_month ||--o{ fact_park_month : "month_key"
    dim_park ||--o{ fact_park_month_reservations : "park_key"
    dim_month ||--o{ fact_park_month_reservations : "month_key"
    dim_park ||--o{ fact_park_month_news : "park_key"
    dim_month ||--o{ fact_park_month_news : "month_key"
    dim_month ||--|| fact_month_gkg : "month_key"
    dim_park ||--o{ dim_facility : "park_key"
    dim_park ||--o{ fact_reservation : "park_key"
    dim_facility ||--o{ fact_reservation : "facility_key"
    dim_date ||--o{ fact_reservation : "start_date_key, order_date_key"
    dim_time_of_day |o--o{ fact_reservation : "order_time_key"
    dim_park ||--o{ fact_news_match : "park_key"
    dim_date ||--o{ fact_news_match : "file_date_key"
    dim_time_of_day ||--o{ fact_news_match : "file_time_key"
    dim_date ||--o{ fact_gkg_file : "file_date_key"
    dim_time_of_day ||--o{ fact_gkg_file : "file_time_key"
    dim_park ||--o{ fact_park_day : "park_key"
    dim_date ||--o{ fact_park_day : "date_key"
```

The grain ladder is transaction or 15-minute file, then park x day, then park x month, and each step up is a
`GROUP BY`. For 2015–2025 the same totals hold at every level: 7,521,456 reservations, 612,919 news matches and
703,098,249 GKG records ([`grain_ladder.csv`](docs/star_runs/dashboard/grain_ladder.csv)). The columns, keys,
gates and how to aggregate each measure are in [`docs/star_schema.md`](docs/star_schema.md).

## Analytics

The question is answered three ways: eight SQL queries on the stars (in-sample), two pre-registered forecast tests on
held-out months ([Week 8 tests](#week-8-tests)), and a dashboard that shows both. The demo page and an MCP server for
Claude serve the same results outside Databricks.

### Queries

Eight queries in `databricks/queries/`, each one file of plain Spark SQL on the 13 star tables, run by `11_queries`.
It ran on Databricks on 2026-12-02 from commit a4c66ef, and every check passed. `tests/check_queries.py`, an
independent recomputation without Spark, gives the same values in every cell. The full results are the CSV files in
[`docs/star_runs/queries/`](docs/star_runs/queries/); each query, its techniques and its result (in full for Q03 and Q07,
as a summary for the others) are in [`docs/queries.md`](docs/queries.md).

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

### Dashboard

`databricks/dashboard/nps_tourism.lvdash.json` is a Databricks AI/BI dashboard kept as code: `src/dashboard_build.py`
writes it from the SQL files of `databricks/dashboard/datasets/` and the queries q02, q03 and q07. The answer comes
first.

| Page | Widgets | Datasets |
| --- | --- | --- |
| 1 Answer | The question and the answer in one line; counters of the parks where reservations (3 of 5) and news (2 of 5) lowered the held-out forecast error; the MAPE points each signal saved per park over the 21 held-out months, with a card on how to read them; five conclusions with their numbers | `forecast_tests` |
| 2 In-sample: bookings, news and visits | NPS visits per park and month, with lines at the 2020 closure window and at the start of A2's held-out months; the Q02 correlations by days before day 1; r of day-1 bookings and of last month's news per park; the Q07 table and its notes | `park_month`, `q02_otb_lead_times`, `q07_signal_comparison` |
| 3 The 07:00 release rush | A Park filter; timed camping reservations by Pacific hour of the order, stacked by park; the Q03 table | `hour_of_day_pt`, `q03_release_rush` |
| 4 Lakehouse: scale and grain | The pipeline and the GDELT scan; counters of TB scanned (decompressed) and downloaded, GKG files, GKG records, park news matches and reservations; the 13 star tables and their rows; one total at the transaction, day and month grain; camping site-nights per park and night, FY2021-FY2025, with a line at YELL's peak | `heft`, `star_tables`, `grain_ladder`, `site_nights_daily` |

Its ten datasets ran on Databricks on 2026-12-03 (`12_dashboard_check`), and every result equals the committed files
in [`docs/star_runs/dashboard/`](docs/star_runs/dashboard/). How it is built and checked:
[Dashboard in detail](docs/pipeline.md#dashboard).

### Demo page

The [demo page](https://vacucity.github.io/Tourism/) shows the results to anyone, without a Databricks account: the held-out test per
park for both signals; for a park picked on a map, its monthly visits, the hour of day its timed camping reservations
were made and its in-sample correlations; and how the lakehouse was built: its size, a diagram of the pipeline,
the timeline of the Job run and the rows of its 13 tables. `src/demo_build.py` writes it, as `docs/index.html`, from
the committed dataset CSV files of the dashboard, the Job's run report in `docs/job_runs/`, numbers that this README
states and the answer sentence and notes of `src/dashboard_build.py`; the charts are drawn with Plotly.js and the map
with Leaflet.

### Claude + MCP

`src/mcp_server.py` is an MCP server that lets Claude explore the results with SQL. At start it loads 20 tables into
a temporary DuckDB database file: the five parks of `src/ingest/parks.py` and 19 committed CSV files. These are the
monthly visits; four Gold tables (reservations, news and GDELT coverage per month, and camping per campground and
month); `fact_park_day` of the detail star; three dashboard datasets (orders by hour of day, the two tests per park,
the star tables); the monthly outputs of the two forecast tests; and the results of the eight queries. A worker
process opens the file read-only, turns off the database's file, network and extension access, and runs every query
in a read-only transaction. A query that runs longer than 30 s, or crashes DuckDB, ends only the worker, and the next
call starts a new one. The server needs no credentials and serves no row-level data.

| Tool | What it does |
| --- | --- |
| `list_tables` | Every table with its row count, source file and meaning |
| `describe_table` | The columns and types of one table, and its first rows |
| `run_sql` | One read-only `SELECT` (or `WITH ... SELECT`); at most 200 rows, 100 columns and 200,000 characters come back, and a query is stopped after 30 s |

Claude Code started in the repository root finds the server in `.mcp.json` and asks once before starting it. For
Claude Desktop, add it to `claude_desktop_config.json`, with the path of your clone:

```json
{"mcpServers": {"nps-tourism": {"command": "uv", "args": ["run", "--script", "<repository>/src/mcp_server.py"]}}}
```

or, after `docker build -t nps-tourism-mcp .`, use `"command": "docker", "args": ["run", "-i", "--rm",
"nps-tourism-mcp"]`. For example, "In which month did Zion have the most camping reservations on the books at day
1?" is answered by `SELECT month_key, camping_otb FROM park_month_reservations WHERE park_code = 'ZION' AND
otb_complete = 1 ORDER BY camping_otb DESC LIMIT 1`: 2020-08, with 4,827.

`tests/check_mcp.py` checks the server through a real MCP client session: the three tools, every table's row count
against its CSV file, four results this README states, 29 statements it must refuse, each for its reason (writes,
also inside `WITH` and through `json_execute_serialized_sql`; file and network reads; extensions; settings; two
statements at once; an expression too deep; a result too wide), the row and reply caps, the timeout, and that the
server still answers after a query nested 50,000 levels deep. CI runs it on the server as a local process and, in
the `mcp-docker` job, in its container.

## Week 8 tests

The proposal named the project's two riskiest assumptions and a test for each.

**A1: the full GDELT archive can be scanned on schedule and matched precisely.** Details are in
[`docs/week8/a1_gdelt_test.md`](docs/week8/a1_gdelt_test.md).

| Pass condition | Result |
| --- | --- |
| Every checksum verifies | Met: 672 of 672 files in the test week (2025-01-06 to 2025-01-12) |
| A rerun reproduces the counts | Met: 914,630 records and 388 matches, 0 differences |
| The projected full scan takes 7 days or less | Met: projected 26 hours at 30.9 MB/s; the full scan took 24.5 hours |
| At least 90% of checked matches are about the park | **Not met: 34 of 100.** The park name often appears in articles about something else: syndicated stories reprinted many times, travel lists, and the TV series *Yellowstone* |

A refined rule requires the park name in the article's URL path. On the same 100 labels it keeps 28 matches, 27 of
them about the park, and drops 7 of the 34 relevant matches. The rule was chosen after seeing these labels, so part 2
checked it on fresh matches.

**A1 part 2: not met.** The rule, frozen as R0 in `src/gdelt_url_rule.py`, was checked on 200 random matches that
pass it, 40 per park, under rules committed before the sample was drawn. The rules are in
[`a1_part2_spec.md`](docs/week8/a1_part2_spec.md) and the result in
[`a1_part2_result.md`](docs/week8/a1_part2_result.md).
- The weighted precision is P = 0.5022 (95% interval 0.4080-0.5964), against the bar 0.90. A1's fourth condition
  stays not met, and R0 is not changed.
- Every park is below the per-park bar of at least 33 of 40: GRCA 22, GRSM 19, YELL 22, YOSE 25 and ZION 17 of 40.
- 114 rows were labeled from the article content. For the other 86, neither the article nor its archive copy
  showed the text, and they were set to 0 without being read; P counts them as 0. Without them, P is 0.9004 over the
  114 read rows, which are not a random subset of the sample. Neither number is the precision of the matches that
  pass the rule.
- The news forecast test marked its result below the bar, for the pooled precision and for all five parks
  ([`news_test_result.md`](docs/week8/news_test_result.md)).

**A2: reservations are usable leading signals.** Details are in
[`docs/week8/a2_mysql_test.md`](docs/week8/a2_mysql_test.md), [`a2_part2_spec.md`](docs/week8/a2_part2_spec.md)
and [`a2_part2_result.md`](docs/week8/a2_part2_result.md).
- **Part 1 passed.** FY2017 and FY2024 were loaded into MySQL with 79 facilities mapped to the five parks. The
  reconciliation difference is 0 in all 10 (fiscal year, park) rows, and the 17 key checks are 0. All eleven years
  were then loaded with the same result in 55 rows.
- **Part 2 passed: R is lower in 3 of 5 parks, the minimum the proposal set.**
  - Two forecasts were compared. B is a seasonal baseline. R adjusts B by the camping reservations on the books at
    the start of each month. Both were scored by MAPE (mean absolute percentage error; lower is better).
  - Training ran from 2015 to 2023 without the 2020 closures. The held-out months are 2024-01 to 2025-09.
  - The rules and code were committed before the reservations were extracted from MySQL. Some 2024–2025 visit
    summaries, including GRCA's July–September 2025 visits, had been seen before the rules were fixed. The spec lists
    them, and no rule uses them.
  - R has the lower MAPE in GRCA (15.89 against 16.39), YOSE (8.06 against 8.19) and ZION (10.12 against 12.40).
  - R does not have the lower MAPE in GRSM (13.09 against 12.39) or YELL (21.93 against 16.97).
  - Of the three parks where R is lower, only ZION's reservation effect is more than twice its standard error. GRCA's
    margin comes from July to September 2025, and YOSE's margin is 0.13 points.
  - A seasonal baseline with a post-2020 level (secondary check S6) has a lower MAPE than R in GRCA (11.93), YELL
    (7.92) and ZION (9.19).

**News forecast test: descriptive, marked below the precision bar.** The rules are in
[`news_test_spec.md`](docs/week8/news_test_spec.md) and the result in
[`news_test_result.md`](docs/week8/news_test_result.md).
- A2's test was run again with the news signal in place of reservations. R adjusts B by the park's URL-rule news
  matches per million GKG records in the month before. 08 ran once on Databricks on 2026-11-28.
- R has the lower MAPE in YOSE (8.08 against 8.19) and ZION (12.31 against 12.40), 2 of 5 parks; 3 were needed.
  It does not in GRCA (17.54 against 16.39), GRSM (12.78 against 12.39) or YELL (17.18 against 16.97).
- No news effect is more than twice its standard error. The margins in YOSE and ZION are 0.11 and 0.09 points.
- The URL rule's precision P = 0.5022 is below 0.90, so the whole result and all five parks are marked below the
  bar.


## Findings and conclusions

The held-out results come from the pre-registered tests (A2 and the news test), the in-sample results from the
queries ([`docs/queries.md`](docs/queries.md)).
- **Anticipate.** Held out (21 months, 2024-01 to 2025-09, test A2), camping reservations on the books at day 1
  lowered the forecast error (MAPE) in GRCA (16.39 to 15.89), YOSE (8.19 to 8.06) and ZION (12.40 to 10.12): 3 of 5
  parks, the minimum the proposal set. They raised it in GRSM (12.39 to 13.09) and YELL (16.97 to 21.93). YOSE's
  margin (0.13) is reversed when any one of 6 of its 21 held-out months is left out of the score (a check made
  after the run), and GRCA's comes from 2025-07 to 2025-09. Of GRCA, YOSE and
  ZION, only ZION has a reservation effect (fitted on the training months) more than twice its standard error.
- **Explain.** In-sample, camping reservations on the books at day 1 move with deseasonalized visits in ZION
  (r = 0.489) and GRSM (0.480), weakly in GRCA (0.226); YOSE (0.150) and YELL (0.066) are below the size that can
  be told from 0. Against the same month a year earlier, ZION's r falls to 0.10, so much of its signal is a level
  that changed over several years.
- **News.** Last month's news adds 0.000 to 0.015 of R² to the reservations, except in YELL (0.179), where it comes
  from a negative correlation (-0.417) over 43 months that include the June 2022 flood; without the five flood
  months news adds 0.010 (from `tests/check_queries.py extras`, not one of the queries). The news forecast test is descriptive (2 of 5 parks, 3 needed), and the URL rule is below
  the 0.90 precision bar.
- **The detail.** 29.60% of Yosemite's timed camping reservations (FY2018–FY2025) were made in one hour of the month:
  the 15th, 07:00–07:59 Pacific. Yosemite's median camping lead fell from 85 days (FY2019) to 14 (FY2024–FY2025).
  Zion's reservations of all programs rose 352.4% in FY2020 with shuttle tickets while its visits fell 24.6%: an
  all-program count moves with program launches. The A2 signal counts camping, the only reservation family found in
  every file FY2015–FY2025 for GRCA, GRSM, YOSE and ZION.
- **For the users.** For a plan made when a month starts, the camping book at day 1 improved the held-out forecast
  in ZION with an effect more than twice its standard error; in GRCA and YOSE the gains are small, and in GRSM and
  YELL the seasonal forecast did better. News coverage, as measured here, adds little.

Limits:
- These are correlations, not causes.
- Reservation counts are gross: the files have no status and no cancellation date.
- A seasonal baseline with a post-2020 level (secondary check S6) has a lower MAPE than R in GRCA (11.93), YELL
  (7.92) and ZION (9.19).
- The precision of the news matching rule is P = 0.5022, against the bar 0.90.
- The data are historical batches, one full GDELT scan and one MySQL extract, not a stream.
- Fiscal years run October to September.


## Deployment

The lakehouse runs on Databricks Free Edition, on serverless compute. The ingest scripts, the GDELT scan, the MySQL
OLTP database and the extract run on a laptop (see [Architecture](#architecture)).

### On Databricks

`databricks.yml`, a Declarative Automation Bundle, and `databricks/jobs/nps_pipeline.job.yml` define the Job
`nps_tourism_pipeline`: 10 notebook tasks, 00 to 11 without the run-once tests 06 and 08. It is deployed from the
Databricks web UI; nothing is installed locally.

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

1. In the workspace, create a Git folder from this repository; **Pull** brings it up to date.
2. Run `00_setup` once: it creates the schema and the `landing` and `exports` Volumes. Upload the private
   reservation pull, a `pull_date=` folder of `data/work/landing/ridb_reservations/`, to
   `/Volumes/workspace/nps_tourism/landing/ridb_reservations/`.
3. Open `databricks.yml`, click the **Deployments** icon, choose the target `dev` and click **Deploy**. The job then
   appears under **Bundle resources**.
4. Start a run with the play icon next to `nps_tourism_pipeline` under **Bundle resources**, or in **Jobs &
   Pipelines** with **Run now**. The run page shows the graph and each task's output.
5. When the run has finished, and before any Pull, run `databricks/jobs/job_run_report`. It writes two files to
   `/Volumes/workspace/nps_tourism/exports/job_runs/`; download them to `docs/job_runs/`.
6. In a new workspace, run `06_forecast_test` and `08_news_test` once: they write `a2_forecast_summary` and
   `news_forecast_summary`, which `12_dashboard_check` and the dashboard read.
7. Run `12_dashboard_check`, then import `databricks/dashboard/nps_tourism.lvdash.json` on the Dashboards page
   (Import dashboard from file) and choose a SQL warehouse.

On 2026-12-02 the Job ran once, from commit 7044e1a: all 10 tasks succeeded in 932 seconds
([run report](docs/job_runs/run_142632243777053_r0.md)). After `gold`, `export_gold`, `reservations` and
`gdelt_news` ran side by side: they finished in 105 seconds, while their run times add up to 172. The `queries` task
ran and checked the 8 queries in 67 seconds. The report was written after a Pull to e305d3d and so names
e305d3d, a commit that changed none of the 10 task notebooks or the job definition. The Databricks CLI deploys
the same bundle; its commands,
the notebook-by-notebook order and a planted fault that stops the Job are in
[`docs/run_and_test.md`](docs/run_and_test.md).

### On the laptop

The feeds, the GDELT scan, the MySQL load and the extract run on the laptop: MySQL is local, and serverless compute on
Free Edition reaches only a limited set of trusted domains. From the repository root:

```
uv run python src/ingest/nps_visitation.py
uv run python src/ingest/noaa_weather.py
uv run python src/ingest/federal_holidays.py
uv run python src/ingest/google_trends.py
uv run python src/ingest/gdelt_gkg.py scan --start 2015-02-18 --end 2026-11-08 --workers 6
uv run python src/ingest/ridb_download.py --fiscal-years 2015 2016 2017 2018 2019 2020 2021 2022 2023 2024 2025
uv run python src/load_mysql.py --fiscal-years 2015 2016 2017 2018 2019 2020 2021 2022 2023 2024 2025
uv run python src/extract_reservations.py --database <database>
```

The GDELT export by shard, the MySQL checks and the precision sample are in
[`docs/run_and_test.md`](docs/run_and_test.md).

### The demo page

1. `uv run --no-project --python 3.12 python -I src/demo_build.py` writes `docs/index.html` and `docs/.nojekyll`;
   commit both.
2. On GitHub, under Settings > Pages, choose Deploy from a branch, branch `main`, folder `/docs`. GitHub Pages then
   serves the page at https://vacucity.github.io/Tourism/.

## Getting started

### Prerequisites

- Python 3.12 and [uv](https://docs.astral.sh/uv/).
- For the reservations: a MySQL server with a database and a user for the loader (the load ran on MySQL Server
  26.7), and a `.env` file at the repository root with
  `MYSQL_URL=mysql+pymysql://<user>:<password>@localhost:3306/<database>`. `.env` is git-ignored.
- For the local Spark runs of the tests: Java 17 or 21.
- For the lakehouse: a Databricks workspace; the project uses Free Edition.

### Installation

```
git clone https://github.com/vacucity/Tourism.git
cd Tourism
uv sync
```

Then follow [Deployment](#deployment). The commands that run the pipeline, the local test runs and the Snowflake
steps are in
[`docs/run_and_test.md`](docs/run_and_test.md).

## Testing and CI

Gates inside the notebooks stop a run on bad data before anything is published, and checks outside Databricks
recompute the results without Spark.
- CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) runs on every push and pull request to `main`, with
  four jobs: `offline-checks` (the URL rule self-tests, the A1 part 2 frozen values, a rerun of the A2 test from
  the committed inputs, the Job definition, the run report on a stand-in Jobs API, the dashboard, the demo page and
  the MCP server), `mcp-docker` (the MCP server's image, built and checked in its container),
  `notebooks-01-03-local` and `notebook-07-local` (the notebooks on local PySpark). The badge at the top shows the
  latest run; on 2026-12-06 all 26 finished runs, #1 to #26, had passed.
- `tests/check_detail_star.py`, `tests/check_queries.py` and `tests/check_dashboard.py` recompute the detail star,
  the eight query results and the dashboard datasets without Spark, and compare them with what Databricks wrote.
  `tests/check_gdelt_gold.py` does the same for the GDELT exports. `tests/check_a2_rerun.py` compares a rerun of
  `src/a2_forecast.py` (the code `06_forecast_test` runs) on the committed inputs with what 06 wrote on Databricks.

Details: [`docs/run_and_test.md`](docs/run_and_test.md#ci).

## Project structure

```
Tourism/
├── README.md                    # this page
├── databricks.yml               # the bundle that deploys the Job
├── pyproject.toml, uv.lock      # the Python 3.12 environment (uv)
├── Dockerfile, .dockerignore    # the image of the MCP server
├── .mcp.json                    # the MCP server, for Claude Code
├── .github/workflows/ci.yml     # CI: offline checks, the MCP server in Docker, local Spark runs
├── data/
│   ├── landing/                 # raw feed files and GDELT exports, one pull_date= folder per pull
│   └── work/                    # private local data: RIDB zips, Parquet pulls, GDELT scan database (git-ignored)
├── databricks/
│   ├── notebooks/               # 00_setup ... 11_queries, 12_dashboard_check
│   ├── queries/                 # q01 ... q08: the analytic queries (Spark SQL)
│   ├── dashboard/               # nps_tourism.lvdash.json and datasets/, its SQL files
│   └── jobs/                    # nps_pipeline.job.yml (the Job's tasks), job_run_report.py
├── docs/
│   ├── index.html               # the demo page (GitHub Pages), written by src/demo_build.py
│   ├── Project_proposal.pdf     # the proposal
│   ├── pipeline.md              # every part in detail, with its checks and run evidence
│   ├── run_and_test.md          # the commands that run the pipeline, the local test runs, CI
│   ├── star_schema.md           # the model, its gates and how to aggregate each measure
│   ├── queries.md               # the eight queries and their results
│   ├── gdelt_scan.md            # the GDELT scan runbook
│   ├── star_runs/               # Databricks run outputs and result CSVs
│   ├── job_runs/                # Job run reports
│   ├── week8/                   # Week 8 test specs, results and inputs
│   └── archive/                 # superseded proposal drafts
├── mysql/                       # 01_schema.sql (3NF OLTP schema), 02_checks.sql
├── snowflake/                   # 01-07: the first star schema (history: the trial expired)
├── src/
│   ├── ingest/                  # feed scripts, GDELT scan worker, RIDB downloader
│   ├── load_mysql.py            # RIDB files -> MySQL replay
│   ├── extract_reservations.py  # MySQL -> Parquet + manifest, watermarked
│   ├── a2_forecast.py           # the A2 forecast test; news_forecast.py, the news test
│   ├── gdelt_url_rule.py        # the URL rule; gdelt_sample.py, gdelt_label_page.py: its precision check
│   ├── dashboard_build.py       # writes the dashboard file; dashboard_results.py, its expected results
│   ├── demo_build.py            # writes the demo page from the committed dashboard datasets and the Job run report
│   └── mcp_server.py            # the MCP server: read-only SQL for Claude; mcp_server.py.lock pins its packages
└── tests/                       # recomputations without Spark, the Job, dashboard and MCP checks, the notebook runner
```

## Status

The state of the project on 2026-12-06. Each part in detail, with its evidence:
[`docs/pipeline.md`](docs/pipeline.md#status).

| Part | State |
| --- | --- |
| NPS, NOAA, OPM and Google Trends feeds | Landed in `data/landing/` |
| GDELT 2.0 GKG | Full archive scanned: 403,565 files, 735,225,688 records, 636,731 park matches |
| Reservations in MySQL (3NF) and the extract | 7,586,234 reservations, reconciliation difference 0 in all 55 (fiscal year, park) rows; a second extract found no new or changed rows |
| Bronze, Silver and Gold | Ran on Databricks; again as tasks of the Job on 2026-12-02 |
| Monthly star and detail star | Ran on Databricks on 2026-12-01, every gate passed ([09](docs/star_runs/09_star_schema.html), [10](docs/star_runs/10_detail_star.html)) |
| Queries | Ran on Databricks on 2026-12-02; equal an independent recomputation ([results](docs/star_runs/queries/)) |
| Databricks Job | Ran on 2026-12-02, all 10 tasks succeeded ([run report](docs/job_runs/run_142632243777053_r0.md)) |
| Dashboard | Datasets ran on Databricks on 2026-12-03 and equal the committed files ([results](docs/star_runs/dashboard/)) |
| Week 8 tests | A1: 3 of 4 conditions met. A2: passed, 3 of 5 parks. News test: descriptive, 2 of 5 parks |
| Claude + MCP | `src/mcp_server.py`: 20 tables, read-only SQL; CI runs its check as a local process and in Docker |
| Snowflake star | History: `01`–`05` ran and passed in November; the trial expired |
| CI | Passing ([Actions](https://github.com/vacucity/Tourism/actions/workflows/ci.yml)) |

## Team

| Member | Part | Slides of the final presentation |
| --- | --- | --- |
| Chujie Wang | The problem, the answer, the six data sources and what the data showed first | 1–5 |
| Fan Du | The GDELT scan, the landing Volume, reservations in MySQL (3NF) and the watermarked extract | 6–9 |
| You Fu | The Databricks Job with Bronze, Silver and Gold and its gates, the grain of the two stars, queries Q03–Q05 | 10–13 |
| Tianyang Zhang | Query Q07, the held-out forecast tests, the news result, the dashboard, demo page and MCP server, and the recommendation | 14–19 |

## Acknowledgments

Data sources: news data from the GDELT Project (https://www.gdeltproject.org/). Reservation data from the Recreation Information Database (RIDB), Recreation.gov. Search interest from Google Trends (https://www.google.com/trends). Visits from the National Park Service, weather from NOAA NCEI and federal holidays from the U.S.
Office of Personnel Management.





