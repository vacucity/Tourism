# Queries on the star

Eight queries answer the project question from the warehouse: do reservation activity and news coverage help
explain or anticipate monthly visits to YELL, YOSE, GRCA, ZION and GRSM? Each query is one file in
[`databricks/queries/`](../databricks/queries/), in plain Spark SQL. Each reads only the 13 star tables of
`09_star_schema` and `10_detail_star`, by their full names (`workspace.nps_tourism.<table>`), so that a file can run
unchanged in a notebook, in the SQL editor or as the dataset of an AI/BI dashboard. On Databricks they have run in
the notebook `11_queries`, and q02, q03 and q07 also in the notebook `12_dashboard_check` on 2026-12-03, as
datasets of the [dashboard](../README.md#dashboard); the SQL editor has not been tried. Each returns an aggregate small enough for a
slide: per park, park x fiscal year, park x cut-off, park x response or park x season x night type.

`databricks/notebooks/11_queries.py` runs every file, checks it and its result, displays the result and exports
one CSV per query plus `queries.zip` to `/Volumes/workspace/nps_tourism/exports/queries/`.
`tests/check_queries.py` recomputes the eight results without Spark and without the query text.

**Status on 2026-12-02: `11_queries` ran on Databricks, and every check passed.** The query results in this
document are the eight CSV files it exported, in [`star_runs/queries/`](star_runs/queries/).
`tests/check_queries.py`, an independent recomputation in DuckDB and pandas from the private reservation pull,
`data/landing` and the committed Gold exports, gives the same values in every cell (see
[Run on Databricks](#run-on-databricks)). The results are correlations and counts: they do not show that one
series causes another.

| File | Question | SQL techniques | Rows |
| --- | --- | --- | --- |
| `q01_fiscal_year_recovery` | Through the 2020 closures and after, did camping and news move with visits, year by year? | Drill-across of six facts, each summed to park x fiscal year first; fiscal year from `dim_month` and `dim_date`; `COUNT(DISTINCT)` per year; `LAG` and `MAX(CASE ...)` over named windows | 50 |
| `q02_otb_lead_times` | How far ahead do camping reservations anticipate a month's visits? | `VALUES` table of cut-offs; histogram first, then `CROSS JOIN` and conditional `SUM`; `LAG(..., 12)`; calendar-month deviations with `AVG() OVER`; `CORR` | 30 |
| `q03_release_rush` | When are campsites booked? The busiest hour of the day and of the month, in Pacific time | Role-playing `dim_date`; `make_timestamp_ntz` and `convert_timezone`; two-level aggregation with `ROW_NUMBER`; windowed `SUM`; exact `percentile()` | 5 |
| `q04_lead_time_percentiles` | How far ahead are campsites booked, and did it change after 2020? | Exact `percentile()` at five levels; drill-across to the monthly fact as a completeness filter; `COUNT_IF` shares | 44 |
| `q05_program_mix` | What is inside "all reservations"? The program mix per park and fiscal year, next to the visits | Drill-across through the conformed `dim_date`; `HAVING COUNT(*) = 12`; `COUNT_IF` pivot; `ROW_NUMBER` over an aggregate; `LAG` | 50 |
| `q06_news_spike_bookings` | Are news spikes about a park followed by more bookings? | Drill-across of four facts at park x day; trailing 28-day mean and `STDDEV_SAMP` over `ROWS` frames; episode dedup with `MAX() OVER`; `UNION ALL`; exact `percentile()` | 10 |
| `q07_signal_comparison` | Once seasonality is removed, which signal moves with visits, and how much does news add to bookings? | Days rolled up to months, then drill-across; `LAG`; calendar-month deviations; `CORR`; `REGR_SLOPE` and `REGR_INTERCEPT` as window functions | 5 |
| `q08_holiday_night_occupancy` (spare) | Do weekends and holiday weekends fill the campgrounds, in summer and in the rest of the year? | `LEAD` over `dim_date`; `CASE` typing of nights; a per-park-month baseline joined back; ratio of sums; exact `percentile()` | 49 |

Shared rules, from [`docs/star_schema.md`](star_schema.md):
- Drill-across: each fact is aggregated to the common grain first, then the results are joined. `fact_month_gkg`
  and `fact_gkg_file` have no park, so their `records` are summed by month or day before the join, never once per
  park.
- Additivity: news per million is recomputed as `1e6 * SUM(news_url) / SUM(records)`; year-over-year changes are
  recomputed from yearly sums with `LAG`; `lead_days` and `tone` are never summed (percentiles and means);
  camping site-nights (occupancy) are never added to stays (arrivals); distinct campgrounds are counted per year.
- Every division is guarded with `NULLIF` or has a positive denominator, so the queries run in ANSI mode.
- Percentiles use Spark's exact `percentile()`, not `percentile_approx`, so other engines give the same values.
- Counts of reservations are gross: the RIDB files have no cancellation status.

## Q01 Fiscal-year recovery

**Question.** Through the 2020 closures and after, did camping and news move with visits, year by year?

**Why it matters.** It puts the monthly tests on the timeline of the closures and the recovery, and shows that
camping volume can grow faster than visits.

**SQL.** The fiscal year (October to September) is derived in a `dim_month` CTE and taken from `dim_date` in two
roles (the night of `fact_park_day`, the stay start of `fact_reservation`). Six facts are summed to park x fiscal year
on their own and then joined; `fact_month_gkg` is summed to the fiscal year only. `campgrounds` is a
`COUNT(DISTINCT facility_key)` per year. Indexes are 100 x the year / FY2019 through `MAX(CASE ...)` over a
per-park window, and the year-over-year change is `LAG` over the yearly sums.

**Result** ([CSV](star_runs/queries/q01_fiscal_year_recovery.csv), 50 rows):

| | GRCA | GRSM | YELL | YOSE | ZION |
| --- | --- | --- | --- | --- | --- |
| FY2020 visits, change against FY2019 | -47.8% | -7.1% | -11.2% | -42.1% | -24.6% |
| FY2025 visits index (FY2019 = 100) | 74.6 | 94.6 | 117.8 | 96.0 | 113.5 |
| FY2025 camping stays index | 97.3 | 143.8 | NULL | 148.0 | 101.5 |
| FY2025 camping site-nights index | 97.9 | 125.5 | NULL | 132.1 | 96.1 |
| Campgrounds with camping stays, FY2016 / FY2019 / FY2025 | 2 / 2 / 3 | 17 / 20 / 22 | 0 / 0 / 5 | 8 / 9 / 15 | 1 / 2 / 2 |

FY2020 had closed months (0 visits) at GRCA (1), YELL (1) and YOSE (2). YELL has no camping stays before FY2021,
so its FY2019 base is 0 and its camping indexes are NULL. URL-rule news per million GKG records peaked at YELL in
FY2022 (288.4, index 270.9), the year its visits fell 30.6%; at YOSE it went from 86.4 in FY2019 to 24.6 in FY2025.

**Finding.** In FY2025, visits stood at 74.6 (GRCA), 94.6 (GRSM), 96.0 (YOSE) and 113.5 (ZION) against FY2019 = 100,
while camping stays stood at 97.3, 143.8, 148.0 and 101.5. Over the same years the campgrounds taking camping
reservations went from 20 to 22 at GRSM and from 9 to 15 at YOSE. Most of the camping growth is at the campgrounds
that already had camping stays in FY2019: their stays reached 131.4 (GRSM) and 135.9 (YOSE) in FY2025, and the other
campgrounds hold 28% and 25% of the increase (`check_queries.py extras`, not one of the queries). The warehouse has no
campsite capacity, so it cannot show whether sites were added inside a campground. This is the setting of the A2
forecast test, where GRSM fits well in-sample but failed the held-out test.

The years are fiscal years (FY), not the calendar years that NPS reports.

## Q02 On-the-books lead times

**Question.** How far ahead do camping reservations anticipate a month's visits?

**Why it matters.** A2 used one cut-off, the camping stays on the books at 00:00 UTC on day 1 of the stay month.
This query adds cut-offs 30 to 150 days earlier and shows how much of the day-1 book exists at each, and whether the
signal is there that early.

**SQL.** The camping reservations are first aggregated to a histogram (park x stay month x days from the order to
day 1), then `CROSS JOIN`ed with a `VALUES` table of six cut-offs and summed conditionally. The result is joined
onto the complete 660-row monthly grid of `fact_park_month_reservations` and `fact_park_month`. Three correlations
with log visits, from naive to strict: raw; against the park's mean for the same calendar month (A2's "usual",
`AVG() OVER`); against the same month a year earlier (`LAG(..., 12)`). Sample: complete months
(`otb_complete = 1`) without the 2020-03..2020-12 closure window that A2 left out: 110 months per park, 43 for YELL
(2022-03..2025-09).

**Result** ([CSV](star_runs/queries/q02_otb_lead_times.csv), 30 rows), in the order GRCA / GRSM / YELL / YOSE / ZION:

| Cut-off | Share of the day-1 book already in | Correlation against the usual calendar month | Correlation against the same month a year earlier |
| --- | --- | --- | --- |
| Day 1 | 1 / 1 / 1 / 1 / 1 | 0.226 / 0.480 / 0.066 / 0.150 / 0.489 | 0.261 / 0.319 / -0.313 / 0.033 / 0.096 |
| 30 days before | 0.715 / 0.635 / 0.680 / 0.767 / 0.714 | 0.345 / 0.438 / -0.573 / 0.149 / 0.510 | 0.300 / 0.222 / -0.540 / 0.004 / 0.076 |
| 90 days before | 0.403 / 0.356 / 0.507 / 0.596 / 0.552 | 0.285 / 0.353 / -0.722 / 0.099 / 0.464 | 0.236 / 0.087 / -0.651 / 0.011 / 0.140 |

The raw correlation is 0.754 to 0.947 at every park and cut-off except YOSE at 150 days (0.338), where only 0.009 of
the day-1 book is in. For 110 independent months, |r| below about 0.19 cannot be told from 0 (about 0.30 for 43).

**Finding.** Against the usual calendar month, camping bookings on the books at day 1 move with visits in ZION
(r = 0.49) and GRSM (0.48) and weakly in GRCA (0.23). In YOSE (0.15) and YELL (0.07) the correlation is below the
size that can be told from 0. Without YELL's five flood months 2022-06..2022-10 it is 0.39 over 38 months
(`check_queries.py extras`, not one of the queries). Thirty days earlier, with 64-77% of the day-1 book in, the
correlations are about the same in ZION (0.51), GRSM (0.44) and YOSE (0.15) and higher in GRCA (0.35). YELL's 43
months include the June 2022 flood closure, and gross counts keep the bookings that the closure cancelled; its
correlations from 30 days on are negative.

Against the same month a year earlier, the strict measure, the day-1 correlation falls to 0.10 in ZION and 0.03 in
YOSE, and to 0.32 in GRSM; in GRCA it is 0.26, about its 0.23 against the usual month; in YELL it is -0.31. So much
of ZION's signal is a level that changed over several years. A2 points the same way: in its S6 check a post-2020
level alone (B+POST, MAPE 9.19) beat reservations (primary R, 10.12) in ZION; with the level in both models, R+POST
was still lower than B+POST there.

This is in-sample and descriptive; A2 is the held-out test.

## Q03 The release rush

**Question.** When are campsites booked? On one clock, Pacific time: the busiest hour of the day and of the month,
how concentrated each is, and how far ahead the reservations of the busiest hour of the day book.

**Why it matters.** The monthly facts count each reservation in its stay month and cannot show when it was made.
This is the clearest case of what the detail shows that months hide. It also re-checks a design-phase figure: 29.6%
of Yosemite's timed camping reservations on the 15th between 07:00 and 07:59 Pacific.

**SQL.** `dim_date` plays the order-date role. The UTC order instant is rebuilt from the order date and the
15-minute UTC slot of `dim_time_of_day` with `make_timestamp_ntz`, then converted with
`convert_timezone('UTC', 'America/Los_Angeles', ...)` on a `TIMESTAMP_NTZ`, which does not depend on the session
time zone. The inner join to `dim_time_of_day` keeps the files with order times (FY2018-FY2025). Two-level
aggregation (day of month x hour, then hour) with `ROW_NUMBER` picks the busiest hour and the two busiest cells
from the data; exact `percentile()` gives the median `lead_days` inside and outside the busiest hour of the day.

**Result** ([CSV](star_runs/queries/q03_release_rush.csv), 5 rows):

| Park | Timed camping reservations | Busiest hour of the day (PT), share | Busiest hour of the month, share | In its first 15 minutes | Next-busiest hour of the month | Median lead days, busiest hour of the day / other hours |
| --- | --- | --- | --- | --- | --- | --- |
| GRCA | 490,422 | 07, 8.12% | 15th 07:00, 0.41% | 0.19% | 0.36% | 181 / 39 |
| GRSM | 496,530 | 07, 10.08% | 1st 07:00, 0.40% | 0.19% | 0.40% | 91 / 23 |
| YELL | 87,526 | 07, 22.60% | 24th 07:00, 5.06% | 3.47% | 1.15% | 90 / 30 |
| YOSE | 863,542 | 07, 36.97% | 15th 07:00, 29.60% | 20.04% | 1.97% | 131 / 8 |
| ZION | 379,445 | 07, 21.40% | 1st 07:00, 0.88% | 0.61% | 0.79% | 15 / 24 |

The design figure holds: 255,607 of 863,542 Yosemite timed camping reservations (0.2960) were made on the 15th between
07:00 and 07:59 Pacific.

**Finding.** 29.6% of Yosemite's 863,542 timed camping reservations (FY2018-FY2025) were made in one hour of the
month, the 15th at 07:00-07:59 Pacific: 20.0% in its first 15 minutes, against 2.0% in the next-busiest hour of the
month. Reservations made in Yosemite's 07:00 Pacific hour on any day of the month (36.97% of them) book a median 131
days ahead, against 8 days for the other hours. 07:00 Pacific is the busiest hour of the day in all five parks, but
in the other four the busiest hour of the month holds 0.4% to 5.1%.

The data show the concentration, not its cause: release rules are not in the warehouse. Order times exist in the
FY2018-FY2025 files only, and YELL has camping stays from FY2021 on.

## Q04 Lead-time percentiles

**Question.** How far ahead are campsites booked, and did it change after 2020?

**Why it matters.** The monthly star stores only "on the books at day 1". When the share booked ahead changes from
year to year, a fixed "usual" booking level, A2's baseline, drifts.

**SQL.** Exact `percentile()` at 0.10, 0.25, 0.50, 0.75 and 0.90 of `lead_days` (stay start date - UTC order date),
by park and fiscal year of the stay. A drill-across join to `fact_park_month_reservations` on its unique
park x month key keeps the complete months only, without fan-out. `share_on_books_day1 = SUM(is_otb) / COUNT(*)`.

**Result** ([CSV](star_runs/queries/q04_lead_time_percentiles.csv), 44 rows: GRCA, GRSM, YOSE and ZION for FY2016-FY2025, YELL for
FY2022-FY2025, FY2022 = 2022-03..09). Median lead days:

| Park | FY2016 | FY2017 | FY2018 | FY2019 | FY2020 | FY2021 | FY2022 | FY2023 | FY2024 | FY2025 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| GRCA | 41 | 46 | 49 | 44 | 82 | 40 | 39 | 41 | 40 | 41 |
| GRSM | 24 | 26 | 26 | 22 | 23 | 26 | 28 | 28 | 27 | 26 |
| YELL | | | | | | | 121 | 48 | 17 | 14 |
| YOSE | 69 | 96 | 67 | 85 | 129 | 51 | 22 | 24 | 14 | 14 |
| ZION | 94 | 102 | 25 | 15 | 33 | 14 | 14 | 26 | 49 | 59 |

Share on the books at day 1: YOSE 0.689 (FY2019), 0.527 (FY2024), 0.536 (FY2025); YELL 0.829 (FY2022) to 0.556
(FY2025); GRCA 0.658-0.691 apart from FY2020 (0.778). YOSE's share booked 120 or more days ahead went from 0.434
(FY2019) to 0.122 (FY2025), and its 90th percentile from 145 to 125 days.

**Finding.** Booking lead times moved in three parks. Yosemite's median camping lead fell from 85 days in FY2019 to
14 in FY2024-FY2025, and its share on the books at day 1 from 0.69 to 0.53-0.54. Yellowstone's fell from 121 days
(FY2022, March-September) to 14 (FY2025). Zion's went from 94-102 days (FY2016-FY2017) to 14-15 (FY2019,
FY2021-FY2022) and back to 59 (FY2025). GRCA (39-49 days outside FY2020) and GRSM (22-28) stayed put.

## Q05 Program mix

**Question.** What is inside "all reservations"? The program mix per park and fiscal year, next to the visits, with
the busiest non-camping program.

**Why it matters.** `fact_park_month_reservations` has only camping and all-program counts. The detail shows what
moves the all-program count. That is why A2's leading signal is camping on the books, and why `all_stays` should
not be read as demand.

**SQL.** `dim_date` is the conformed dimension of the drill-across: a reservation gets its fiscal year through its
stay start date, a month through the date of its first day (`month_key * 100 + 1`). Each fact is summed to
park x fiscal year on its own; `HAVING COUNT(*) = 12` keeps whole years of visits. A `COUNT_IF` pivot splits the
program families of 05. `ROW_NUMBER` over an aggregate picks the busiest non-camping facility (public
Recreation.gov name from `dim_facility`). Changes are recomputed from the yearly sums with `LAG`.

**Result** ([CSV](star_runs/queries/q05_program_mix.csv), 50 rows, 18 columns), selected rows:

| Park, FY | Visits change | All reservations | Change | Non-camping share | Busiest non-camping program |
| --- | --- | --- | --- | --- | --- |
| ZION FY2019 | +1.0% | 42,481 | +10.3% | 0.0% | none |
| ZION FY2020 | -24.6% | 192,170 | +352.4% | 76.0% | Zion National Park Shuttle Tickets (146,011) |
| ZION FY2025 | +2.3% | 337,638 | +1.7% | 87.2% | Angels Landing: Spring (91,050) |
| YOSE FY2022 | +12.0% | 605,288 | +4.2% | 80.0% | Yosemite National Park Ticketed Entry (316,741) |
| YOSE FY2023 | +2.9% | 271,526 | -55.1% | 56.9% | Half Dome Permits (76,795) |
| YOSE FY2024 | +13.4% | 606,941 | +123.5% | 76.8% | Yosemite National Park Ticketed Entry (311,293) |
| GRSM FY2023 | -1.8% | 176,911 | +53.9% | 59.4% | Great Smoky Mountains National Park Parking Tag (61,008) |
| GRCA FY2024 | +5.6% | 103,437 | +44.9% | 31.5% | Grand Canyon National Park Backcountry Permits (30,456) |

YOSE's ticketed-entry reservations were 207,808, 421,161 and 316,741 in FY2020-FY2022, 9,097 in FY2023 and 311,293
in FY2024. Through FY2020 all of YELL's reservations belong to its snowmobile access program (219 to 946 a year);
camping stays and fishing permits start in FY2021.
Camping per 1,000 visits ranges over GRCA 10.4-14.9, GRSM 3.1-5.7, YOSE 19.2-35.7 and ZION 6.4-13.9 in FY2016-FY2025,
against 10.4-21.5, 3.3-15.9, 22.1-181.9 and 6.4-69.3 for all reservations per 1,000 visits.

**Finding.** The all-program reservation count follows program launches, not visits. Zion's reservations rose
352.4% in FY2020 with shuttle tickets while its visits fell 24.6%. Yosemite's fell 55.1% in FY2023, the year with
almost no ticketed entry, while its visits rose 2.9%. By FY2025 non-camping programs are 87.2% of Zion's, 73.2% of
Yosemite's and 64.0% of Great Smoky Mountains' reservations, so camping is the only family with a comparable
series: from FY2016 in four parks and from FY2021 in Yellowstone.

The fiscal year here is that of the stay start. Lottery, permit and ticket counts are reservations, not visitors.

## Q06 News spikes and bookings

**Question.** Are news spikes about a park followed by more bookings?

**Why it matters.** This is the "how much does news add" question at the finest grain and on the booking side. If
coverage drove demand, bookings should rise in the week after a spike. Months cannot show this.

**SQL.** Four facts are aggregated to park x day and joined on the complete `fact_park_day` grid: URL-rule matches
(`fact_park_day`), GKG records (`fact_gkg_file`, summed by day first), reservations by UTC order date
(`fact_reservation`) and mean tone (`fact_news_match`). A spike is the first day of an episode whose matches per
million records are at least 4 standard deviations above the mean of the 28 days before (trailing `AVG` and
`STDDEV_SAMP` over `ROWS` frames, at least 21 of the 28 days with an ok GKG file, so with a defined rate, 0 matches
included), with at least 10 matches. An ordinary day has no such
day within 7 days on either side. The response is the reservations ordered in the 7 days after / the 7 days before
(one of each weekday on both sides), when at least 20 were ordered before; days 2015-04-01..2024-12-31.
`se_pct_up` is the standard error of the spike share if spikes behaved like ordinary days.

**Result** ([CSV](star_runs/queries/q06_news_spike_bookings.csv), 10 rows). Share of days whose orders rose, spike days against ordinary days:

| Park | Spike days (all / camping) | All reservations | Camping reservations | Mean tone, spike / ordinary days |
| --- | --- | --- | --- | --- |
| GRCA | 74 / 74 | 44.6% vs 48.6% (-0.69 SE) | 41.9% vs 48.6% (-1.16 SE) | -1.66 / 0.13 |
| GRSM | 51 / 51 | 54.9% vs 48.5% (+0.91 SE) | 49.0% vs 49.6% (-0.09 SE) | -0.71 / 0.99 |
| YELL | 37 / 33 | 48.6% vs 38.5% (+1.26 SE) | 30.3% vs 44.6% (-1.64 SE) | -3.12 / -0.69 |
| YOSE | 77 / 76 | 45.5% vs 44.2% (+0.23 SE) | 38.2% vs 43.6% (-0.95 SE) | -1.51 / -0.18 |
| ZION | 45 / 45 | 46.7% vs 47.7% (-0.14 SE) | 46.7% vs 44.7% (+0.27 SE) | -1.36 / 0.72 |

(Mean tone of the "all reservations" rows; the SE units are spike minus ordinary divided by `se_pct_up`.)

**Finding.** News spikes are not followed by a measurable rise in bookings. In all 10 park x response rows the
share of spikes followed by more orders differs from ordinary days by -14.3 to +10.1 points, -1.64 to +1.26 standard
errors. Spike days carry more negative tone than ordinary days in all five parks. With 33 to 77 spikes per park,
`se_pct_up` is 5.7 to 8.7 points, so only a difference of about 11 to 17 points or more would reach 2 standard
errors: a smaller rise cannot be told apart from ordinary days.

The URL rule is below the precision bar: P = 0.5022 against 0.90 (A1 part 2). P counts as 0 the 86 sampled rows that
were set to 0 without being read; over the 114 read rows it is 0.9004, and, in A1's words, neither number is the
precision of the frame. The thresholds were set during exploration, not pre-registered: the result is descriptive.

## Q07 Signal comparison

**Question.** Once seasonality is removed, which signal moves with visits: bookings at day 1, last month's news,
last month's search interest, this month's site-nights or this month's news? And how much does news add to what
bookings already say?

**Why it matters.** This is the conclusion table. Signals known before the month starts sit next to signals known
only afterwards, and `r2_added_by_news` measures what news adds beyond reservations.

**SQL.** `fact_park_day` is rolled up to the month through `dim_date.month_key`, then joined with the monthly facts;
`fact_month_gkg` joins by month only. `LAG` gives last month's news and search interest. Every signal and log visits
are taken minus the park's mean for the same calendar month. `REGR_SLOPE` and `REGR_INTERCEPT` as window functions
remove from last month's news the part that bookings predict; the squared correlation of visits with the rest is the
R^2 that news adds (the squared semi-partial correlation). Same sample as Q02.

**Result** ([CSV](star_runs/queries/q07_signal_comparison.csv), 5 rows):

| Park | Months | Bookings at day 1 | News, last month | Search, last month | Site-nights, same month | News, same month | R^2 bookings | R^2 added by news |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| GRCA | 110 | 0.226 | -0.029 | 0.195 | -0.105 | -0.050 | 0.051 | 0.000 |
| GRSM | 110 | 0.480 | -0.051 | -0.216 | 0.531 | -0.250 | 0.230 | 0.000 |
| YELL | 43 | 0.066 | -0.417 | -0.217 | 0.218 | -0.496 | 0.004 | 0.179 |
| YOSE | 110 | 0.150 | -0.056 | 0.211 | 0.181 | -0.178 | 0.023 | 0.002 |
| ZION | 110 | 0.489 | -0.151 | 0.338 | 0.444 | -0.006 | 0.239 | 0.015 |

`check_queries.py` computes `r2_added_by_news` another way, as R^2(visits ~ bookings + news) - R^2(visits ~ bookings)
from two least-squares fits, and gets the same values. The day-1 bookings column equals Q02 at cut-off 0.

**Finding.** Once seasonality is removed, bookings on the books at day 1 explain, in-sample, 24% and 23% of the
remaining month-to-month variation in ZION and GRSM visits (5% GRCA, 2% YOSE, 0.4% YELL). In this table last month's
news correlates with visits between -0.42 and -0.03, never positively, and adds at most 1.5 points of R^2 to bookings
in four parks. In YELL it adds 17.9 points through a negative correlation (-0.42): more news in the month before,
fewer visits than usual. Without its five flood months 2022-06..2022-10 (38 months left; `check_queries.py extras`,
not one of the queries), YELL's bookings correlate at 0.394, news adds 1.0 point, and last month's news
correlates at +0.138, below the about 0.32 that 38 months can tell from 0. News here is the URL-rule count,
which is below the precision bar (Q06); a noisy measure pulls correlations toward 0. These are correlations, not
effects of one series on the other.

`search_index` is scaled within each park, so it is compared within a park only. Site-nights and same-month news are
known only after the month and are there for contrast.

## Q08 Holiday and weekend nights (spare)

**Question.** Do weekends and holiday weekends fill the campgrounds, and does that differ between summer and the rest
of the year?

**Why it matters.** `dim_month` has only monthly holiday counts. At the night grain, the holiday flags of `dim_date`
type each night.

**SQL.** `LEAD` over `dim_date` gives the next day's holiday status (the night before a holiday). Each night of
`fact_park_day` (camping site-nights, 2015-01-01..2025-09-30) is typed with `CASE` and compared with the mean
ordinary Sun-Thu night of the same park and month (a baseline joined back; park-months under 20 site-nights are left
out). The pooled uplift is a ratio of sums; median, p10 and p90 are exact percentiles of the night-level ratios.

**Result** ([CSV](star_runs/queries/q08_holiday_night_occupancy.csv), 49 rows). Pooled uplift against the ordinary Sun-Thu night of the same
park-month, in the order GRCA / GRSM / YELL / YOSE / ZION:

| Night | Jun-Aug | Sep-May |
| --- | --- | --- |
| Fri or Sat night | 1.05 / 1.31 / 1.02 / 0.99 / 1.01 | 1.09 / 1.46 / 1.08 / 1.10 / 1.06 |
| Night before a long-weekend holiday | 1.15 / 1.30 / 1.18 / 0.95 / 1.02 | 1.21 / 1.72 / 1.41 / 1.21 / 1.15 |

In June-August YOSE averages about 1,000 camping site-nights on every night type (Sun-Thu 1,024; p10-p90 of the
night ratios 0.92-1.08); ZION's Sun-Thu p10-p90 is 0.95-1.05. The season is set by the month of the night, which
leaves 10 June-August nights before a long-weekend holiday per park (7 for YELL).

**Finding.** In June-August, camping site-nights at Yosemite and Zion are the same on every night of the week:
Fri/Sat nights are 0.99x and 1.01x the ordinary Sun-Thu night of the same month, and nights before a long-weekend
holiday 0.95x and 1.02x, while GRSM's summer Fri/Sat nights are 1.31x. Outside summer, the nights before long-weekend
holidays are 1.15x-1.72x in all five parks. Site-nights count Recreation.gov reservations only, and the warehouse
has no campsite capacity.

## Closing the loop

- **What anticipates visits.** In-sample, camping reservations on the books at day 1 move with deseasonalized visits in
  ZION (r = 0.49, R^2 0.24) and GRSM (0.48, 0.23) and weakly in GRCA (0.23); in YOSE (0.15) and YELL (0.07) the
  correlation is below the size that can be told from 0 (Q07). Without YELL's 2022 flood months it is 0.39
  (`check_queries.py extras`). Thirty days earlier the correlations are about the same in ZION (0.51), GRSM (0.44) and
  YOSE (0.15), higher in GRCA (0.35) and negative in YELL (-0.57; its 43 months include the 2022 flood closure)
  (Q02). Against the same month a year earlier they fall to 0.10 in ZION and 0.03 in YOSE (Q02), so much of ZION's
  signal is a level that changed over several years. Held out, in A2, reservations lowered the error in GRCA, YOSE
  (by 0.13 MAPE points, a margin that one left-out month can reverse) and ZION, but not in GRSM (13.09 against 12.39)
  or YELL. GRSM's camping stays reached 143.8 against visits at 94.6 (FY2019 = 100, Q01), mostly at campgrounds that
  already had camping stays in FY2019 (131.4); with 17 continuing campgrounds held fixed, A2's S1 makes R lower (12.14
  against 12.39). These are correlations, not causes.
- **What the detail shows that months hide.** Yosemite takes 29.6% of its timed camping reservations in one hour a
  month, the 15th at 07:00-07:59 Pacific (Q03). Lead times moved: Yosemite's median from 85 to 14 days and
  its share on the books at day 1 from 0.69 to 0.53 (Q04), so a fixed "usual" booking level drifts. The all-program
  count follows program launches, so camping is the only like-for-like reservation series (Q05). Summer site-nights
  at Yosemite and Zion are flat across the week (Q08).
- **How much news adds.** Little, as measured by the URL rule, which is below the precision bar. In Q07 last month's
  news is never positively correlated with deseasonalized visits and adds at most 1.5 points of R^2 to bookings outside
  YELL, where its 17.9 points come from a negative correlation (Q07). Without YELL's 2022 flood months its correlation
  there is +0.14, which 38 months cannot tell from 0 (`check_queries.py extras`). News spikes are negative-tone
  events with no booking response beyond 1.64 standard errors; rises smaller than about 11 to 17 points could not
  have been seen (Q06). This agrees with the news forecast test (2 of 5 parks, descriptive, below the precision bar
  P = 0.5022).

## On the slides

- Q07: the five-row conclusion table.
- Q03: 29.6% of Yosemite's timed camping reservations in one hour of the month, and the median lead days of its
  busiest hour of the day (07:00 Pacific, any day) against the other hours.
- Q02: the rows at day 1, 30 and 90 days, with the share of the day-1 book and the correlation against the usual
  calendar month.
- Alternate: Q05 (Zion's reservations +352.4% in FY2020 while visits fell 24.6%).

Q01 and Q05 have 14 and 18 columns: show a subset of columns on a slide.

## How to run and check

On Databricks, after `09_star_schema` and `10_detail_star`: run `11_queries` with Run all, download `queries.zip`
from **Catalog > workspace > nps_tourism > Volumes > exports > queries**, and compare it from the repository root.
The last line must be `RESULT: the 8 query results match the recomputation`:

```
uv run --no-project --python 3.12 --with duckdb==2.0.0 --with pandas==2.2.3 --with numpy==2.1.3 python -I tests/check_queries.py compare --results <folder>/queries.zip
```

`compare` requires the same columns in the same order and the same keys; integer columns equal and written without
`.0`; text equal; doubles within 1e-9 relative; and NULL in the same cells. A rounded value one unit off in its last
place is accepted only on an exact rounding midpoint, and reported as a tie.

`tests/check_queries.py expect` writes the full-scale results to the git-ignored `data/work/query_local/expect/`
and prints them. It reads the private pull, so it runs locally only. `tests/check_queries.py extras` prints, from the
same recomputation, the two sets of figures this document cites outside the queries: the camping stays of FY2019
and FY2025 at the campgrounds that already had camping stays in FY2019 (Q01, Closing the loop), and Q02 and Q07 for
YELL without its five flood months 2022-06..2022-10 (Q02, Q07, Closing the loop). On 2026-12-02 it printed the
values quoted here, and its totals equal Q01's camping stays.

## Run on Databricks

On 2026-12-02 `11_queries` ran on Databricks from commit a4c66ef, on the 13 star tables of 09 and 10; its 7 cells
equal the committed notebook. Every check passed for the 8 queries, with ANSI mode on, and it wrote the eight CSV
files and `queries.zip` and read them back. The three code cells took 105 s. The output is in
[`star_runs/11_queries.html`](star_runs/11_queries.html), where the user folder of the workspace path that cell 2
prints is replaced by `<user>`. The eight CSV files are in [`star_runs/queries/`](star_runs/queries/).

`tests/check_queries.py compare` printed `RESULT: the 8 query results match the recomputation` for `queries.zip`
and for the committed CSV folder: 243 rows, and the largest relative difference of a double was 0.

## What has run locally

Before the Databricks run, these ran locally:
- 2026-12-02: `tests/check_queries.py expect` at full scale, with the values that the Databricks run then matched.
- 2026-12-01: `11_queries` on local PySpark 4.3.0 on empty temporary views with the schemas of the 13 star tables
  (a scratch script, not in the repository). Spark accepted all eight query texts, and every cell of 11 ran, the
  export and the read-backs included. With empty views this checks the SQL and the notebook code, not the results.
- 2026-12-02: one local PySpark 4.3.0 run of `09_star_schema`, `10_detail_star` and `11_queries` in one Spark session
  (`tests/run_notebook_local.py`), on the sample of `tests/check_detail_star.py sample`. One scratch step, not in the
  repository, ran between 10 and 11: it cached the 13 star views and wrote them as CSV files to the git-ignored
  `data/work/query_local/star_sample`. Every gate of 09 and 10 passed, every check of 11 passed, and 11 wrote the
  eight CSV files and `queries.zip` (all cells in 3,433 s). `check_queries.py compare --sample-dir
  data/work/detail_local/sample` printed `RESULT: the 8 query results match the recomputation` for the CSV folder and
  for `queries.zip`; the largest relative difference of a double was 0. The sample has synthetic visits, so its
  results are not the real ones, and as a small sample (1% of the reservations, 5% of the GKG files) it gives 8
  rows for Q06 and 3 for Q08 (10 and 49 at full scale).
- 2026-12-02: `11_queries` alone on the 13 CSV files of that step (188 s). Its eight CSV files are byte for byte those
  of the chain run, and `compare --sample-dir` printed the same RESULT line.
- Two earlier attempts at the chain did not finish. On 2026-12-01 one stopped in the first cell of 11 on a config read
  that has since been fixed (09 and 10 had passed every gate), and one stopped in 10 after 2,097 s when the local
  Spark JVM exited (no gate had failed). The command for 09, 10 and 11 in
  [How to run](run_and_test.md#how-to-run), without the scratch step, has not completed a run.
