"""Independent recomputation of the query results of databricks/queries, without Spark and without the query text.

databricks/notebooks/11_queries.py runs the eight query files on the star of 09 and 10 and exports one CSV per query
and queries.zip. This script computes the same eight results from the inputs of 09 and 10 by another code path:
DuckDB only filters, groups and counts rows of the Silver tables; every join, window, correlation, regression,
percentile, ranking and rounding is done here in pandas and numpy. No query file is run or parsed.

Inputs:
- Full scale: the four Silver tables rebuilt with the rules of 05, 07 and 02 by tests/check_detail_star.py from the
  private RIDB pull (the git-ignored data/work/landing/ridb_reservations, the input of 05) and data/landing (GDELT
  exports, OPM holidays); and the monthly Gold tables that 09 copies: visits from
  docs/week8/a2_inputs/a2_inputs_park_month.csv, search interest from the Google Trends landing file (02's rule),
  docs/week8/a2_inputs/gold_park_month_reservations.csv, docs/week8/news_inputs/gold_month_gkg.csv and
  gold_park_month_news.csv.
- With --sample-dir: the eight CSV stand-ins of a sample (tests/check_detail_star.py sample), the inputs of a local
  run of 09 -> 10 -> 11 with tests/run_notebook_local.py. Its gold_park_month has synthetic visits and search
  interest, so its visit-based results are not real.
The star tables are recomputed where a query needs them: fact_park_day (site-nights by a difference array over the
stays, news matches by day, NULL after the last published day and on days without an ok GKG file), the order and
stay dates of fact_reservation (lead_days, is_otb, the order slot of the timed files), dim_date (fiscal year,
weekday, holidays) and dim_facility (facility_key = rank of facility_id).

Modes, run from the repository root:
- expect: the results, written as one CSV per query to --out-dir (default data/work/query_local/expect, or
  expect_sample with --sample-dir; it must lie in data/work/query_local, git-ignored) and printed. They are
  aggregates: per park or coarser, and public facility names in q05.
- compare: the exported results (--results: a folder with the CSV files, or queries.zip) against the
  recomputation, at full scale or with --sample-dir. Same columns in the same order and the same keys; integer
  columns equal and written without ".0"; text equal; doubles equal within 1e-9 relative; NULL (an empty field) in
  the same cells. A rounded value that differs by one unit in its last place is accepted, and reported as a tie,
  only when the unrounded recomputed value lies on the rounding midpoint (within 1e-9 relative). The last line is
  "RESULT: the 8 query results match the recomputation" when they all do.
- extras: two sets of figures that docs/queries.md cites next to the results but that no query returns, at full
  scale only, printed (nothing is written): the camping stays of FY2019 and FY2025 at the campgrounds that already
  had camping stays in FY2019, against all campgrounds (the totals are checked against q01); and q02 and q07 for
  YELL without its five flood months 2022-06..2022-10.

Commands (the pinned versions of the other tests):
  uv run --no-project --python 3.12 --with duckdb==2.0.0 --with pandas==2.2.3 --with numpy==2.1.3 python -I tests/check_queries.py expect
  uv run ... python -I tests/check_queries.py compare --results <folder>/queries.zip
  uv run ... python -I tests/check_queries.py compare --results data/work/query_local/<run>/exports/queries --sample-dir data/work/detail_local/sample
  uv run ... python -I tests/check_queries.py extras
--data-root names the repository whose data/work holds the private pull (default: this repository).
Exit code 0 when the mode succeeds (compare: every result matches), 1 otherwise.
"""
import argparse
import csv
import io
import math
import re
import sys
import time
import zipfile
from datetime import date, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_detail_star as cds  # noqa: E402  (Silver at full scale or from a sample, the FAMILY rule of 05)

ROOT = Path(__file__).resolve().parents[1]
PARKS = cds.PARKS
QUERY_DIR = ROOT / "databricks" / "queries"
VISITS_CSV = ROOT / "docs" / "week8" / "a2_inputs" / "a2_inputs_park_month.csv"
CLOSURE = (202003, 202012)        # the closure window that the A2 forecast test left out
CUTOFFS = [0, 30, 60, 90, 120, 150]
REL = 1e-9                        # relative tolerance for doubles

say = cds.say


# ---------------------------------------------------------------------------------------------------------------
# The eight results: keys, columns in order, integer columns, text columns, and the digits of each rounded double.
# A double column that is not in "digits" is compared unrounded (the exact percentiles).

SPECS = {
    "q01_fiscal_year_recovery": dict(
        keys=["park_code", "fiscal_year"],
        columns=["park_code", "fiscal_year", "visitors", "visitors_yoy_pct", "visitors_index", "camping_stays",
                 "stays_index", "site_nights", "site_nights_index", "campgrounds", "news_url_per_million",
                 "news_index", "closed_months", "complete_months"],
        ints=["fiscal_year", "visitors", "camping_stays", "site_nights", "campgrounds", "closed_months",
              "complete_months"],
        digits=dict(visitors_yoy_pct=1, visitors_index=1, stays_index=1, site_nights_index=1,
                    news_url_per_million=1, news_index=1)),
    "q02_otb_lead_times": dict(
        keys=["park_code", "days_before_day1"],
        columns=["park_code", "days_before_day1", "share_of_day1_book", "months", "corr_raw", "corr_vs_usual_month",
                 "months_vs_last_year", "corr_vs_last_year"],
        ints=["days_before_day1", "months", "months_vs_last_year"],
        digits=dict(share_of_day1_book=3, corr_raw=3, corr_vs_usual_month=3, corr_vs_last_year=3)),
    "q03_release_rush": dict(
        keys=["park_code"],
        columns=["park_code", "timed_camping_reservations", "busiest_hour_pt", "busiest_hour_pct",
                 "busiest_cell_day_of_month", "busiest_cell_hour_pt", "busiest_cell_pct",
                 "busiest_cell_first_15min_pct", "second_cell_pct", "median_lead_days_busiest_hour",
                 "median_lead_days_other_hours"],
        ints=["timed_camping_reservations", "busiest_hour_pt", "busiest_cell_day_of_month", "busiest_cell_hour_pt"],
        digits=dict(busiest_hour_pct=2, busiest_cell_pct=2, busiest_cell_first_15min_pct=2, second_cell_pct=2)),
    "q04_lead_time_percentiles": dict(
        keys=["park_code", "fiscal_year"],
        columns=["park_code", "fiscal_year", "camping_stays", "p10_lead_days", "p25_lead_days", "median_lead_days",
                 "p75_lead_days", "p90_lead_days", "share_on_books_day1", "share_booked_within_7_days",
                 "share_booked_120_days_plus"],
        ints=["fiscal_year", "camping_stays"],
        digits=dict(share_on_books_day1=3, share_booked_within_7_days=3, share_booked_120_days_plus=3)),
    "q05_program_mix": dict(
        keys=["park_code", "fiscal_year"],
        columns=["park_code", "fiscal_year", "visitors", "all_reservations", "camping", "lottery", "permit",
                 "entry_ticket", "activity_pass", "other_programs", "non_camping_pct",
                 "reservations_per_1000_visits", "camping_per_1000_visits", "visitors_change_pct",
                 "reservations_change_pct", "camping_change_pct", "top_non_camping_program",
                 "top_non_camping_reservations"],
        ints=["fiscal_year", "visitors", "all_reservations", "camping", "lottery", "permit", "entry_ticket",
              "activity_pass", "other_programs", "top_non_camping_reservations"],
        text=["top_non_camping_program"],
        digits=dict(non_camping_pct=1, reservations_per_1000_visits=1, camping_per_1000_visits=1,
                    visitors_change_pct=1, reservations_change_pct=1, camping_change_pct=1)),
    "q06_news_spike_bookings": dict(
        keys=["park_code", "response"],
        columns=["park_code", "response", "spike_days", "ordinary_days", "spike_avg_tone", "ordinary_avg_tone",
                 "spike_median_ratio", "ordinary_median_ratio", "spike_pct_up", "ordinary_pct_up", "se_pct_up"],
        ints=["spike_days", "ordinary_days"],
        text=["response"],
        digits=dict(spike_avg_tone=2, ordinary_avg_tone=2, spike_median_ratio=3, ordinary_median_ratio=3,
                    spike_pct_up=1, ordinary_pct_up=1, se_pct_up=1)),
    "q07_signal_comparison": dict(
        keys=["park_code"],
        columns=["park_code", "months", "corr_bookings_day1", "corr_news_prev_month", "corr_search_prev_month",
                 "corr_site_nights_same_month", "corr_news_same_month", "r2_bookings", "r2_added_by_news"],
        ints=["months"],
        digits=dict(corr_bookings_day1=3, corr_news_prev_month=3, corr_search_prev_month=3,
                    corr_site_nights_same_month=3, corr_news_same_month=3, r2_bookings=3, r2_added_by_news=3)),
    "q08_holiday_night_occupancy": dict(
        keys=["park_code", "season", "night_type"],
        columns=["park_code", "season", "night_type", "nights", "avg_site_nights", "pooled_uplift", "median_uplift",
                 "p10_uplift", "p90_uplift"],
        ints=["nights"],
        text=["season", "night_type"],
        digits=dict(avg_site_nights=0, pooled_uplift=2, median_uplift=2, p10_uplift=2, p90_uplift=2)),
}
for _spec in SPECS.values():
    _spec.setdefault("text", [])
    _spec["text"] = ["park_code"] + _spec["text"]


# ---------------------------------------------------------------------------------------------------------------
# Spark semantics, written out

def spark_round(x, digits: int):
    """ROUND(double, d) of Spark: the shortest decimal form of the double (Double.toString), rounded HALF_UP.
    NULL stays NULL. -0.0 becomes 0.0 (a BigDecimal has no negative zero)."""
    if x is None or (isinstance(x, float) and math.isnan(x)) or x is pd.NA:
        return np.nan
    q = Decimal(repr(float(x))).quantize(Decimal(1).scaleb(-digits), rounding=ROUND_HALF_UP)
    return float(q) + 0.0


def is_null(x) -> bool:
    return x is None or x is pd.NA or (isinstance(x, float) and math.isnan(x))


def percentile(values, counts, p: float) -> float:
    """percentile(x, p) of Spark (exact, linear interpolation between the two closest ranks) over a histogram:
    values sorted ascending, counts > 0. NaN when there is no row."""
    values = np.asarray(values, dtype=float)
    counts = np.asarray(counts, dtype=np.int64)
    n = int(counts.sum())
    if n == 0:
        return np.nan
    position = (n - 1) * p
    lower, higher = math.floor(position), math.ceil(position)
    cum = np.cumsum(counts)
    lower_value = values[int(np.searchsorted(cum, lower, side="right"))]
    if higher == lower:
        return float(lower_value)
    higher_value = values[int(np.searchsorted(cum, higher, side="right"))]
    if higher_value == lower_value:
        return float(lower_value)
    return (higher - position) * lower_value + (position - lower) * higher_value


def percentile_of(values, p: float) -> float:
    """percentile(x, p) of Spark over a list of values; NULLs are skipped."""
    v = np.sort(np.asarray([x for x in values if not is_null(x)], dtype=float))
    if len(v) == 0:
        return np.nan
    uniq, counts = np.unique(v, return_counts=True)
    return percentile(uniq, counts, p)


def corr(x, y) -> float:
    """CORR(x, y) of Spark: over the pairs where both are not NULL; NULL with fewer than 2 pairs or when one side
    has no variance (Spark's running update keeps a constant column at exactly 0)."""
    x = np.asarray(x, dtype=float)
    y = np.asarray(y, dtype=float)
    ok = ~(np.isnan(x) | np.isnan(y))
    x, y = x[ok], y[ok]
    if len(x) < 2 or np.all(x == x[0]) or np.all(y == y[0]):
        return np.nan
    dx, dy = x - x.mean(), y - y.mean()
    sxx, syy = float(dx @ dx), float(dy @ dy)
    if sxx == 0 or syy == 0:
        return np.nan
    return float(dx @ dy) / math.sqrt(sxx * syy)


def r2_ols(y, columns) -> float:
    """R^2 of a least-squares fit of y on the columns, with an intercept."""
    X = np.column_stack([np.ones(len(y))] + list(columns))
    beta, *_ = np.linalg.lstsq(X, y, rcond=None)
    residual = y - X @ beta
    total = y - y.mean()
    return 1.0 - float(residual @ residual) / float(total @ total)


def fiscal_year(d) -> int:
    return d.year + 1 if d.month >= 10 else d.year


def fiscal_year_of_key(month_key: int) -> int:
    y, m = divmod(int(month_key), 100)
    return y + 1 if m >= 10 else y


# ---------------------------------------------------------------------------------------------------------------
# Inputs

def newest_trends(landing: Path) -> Path:
    files = sorted(landing.glob("google_trends/pull_date=*/interest_over_time.csv"))
    assert files, f"no Google Trends file under {landing / 'google_trends'}"
    return files[-1]  # the newest pull: every pull holds the full history on one scale (02)


def to_search_index(text: str):
    """02's rule: TRY_CAST(TRY_CAST(search_text AS DOUBLE) AS INT); an empty cell is NULL."""
    try:
        return int(float(text)) if text.strip() != "" else None
    except ValueError:
        return None


def monthly_full(landing: Path) -> dict:
    """The monthly inputs of 09 at full scale, from the committed Gold exports and the Trends landing file."""
    visits = pd.read_csv(VISITS_CSV, usecols=["park_code", "month_key", "visitors"], dtype={"visitors": "Int64"})
    trends = pd.read_csv(newest_trends(landing), dtype=str, keep_default_na=False)
    long = trends.melt(id_vars="date", var_name="park_code", value_name="search_text")
    long["month_key"] = long["date"].str[:4].astype(int) * 100 + long["date"].str[5:7].astype(int)
    long["search_index"] = pd.array([to_search_index(t) for t in long["search_text"]], dtype="Int64")
    pm = visits.merge(long[["park_code", "month_key", "search_index"]], on=["park_code", "month_key"], how="left")
    return dict(pm=pm, **gold_frames(cds.COMMITTED["gold_park_month_reservations"], cds.COMMITTED["gold_month_gkg"],
                                     cds.COMMITTED["gold_park_month_news"]))


def monthly_sample(folder: Path) -> dict:
    """The monthly inputs of 09 from the CSV stand-ins of a sample (synthetic visits and search interest)."""
    pm = pd.read_csv(folder / "gold_park_month.csv", usecols=["park_code", "month_key", "visitors", "search_index"],
                     dtype={"visitors": "Int64", "search_index": "Int64"})
    return dict(pm=pm, **gold_frames(folder / "gold_park_month_reservations.csv", folder / "gold_month_gkg.csv",
                                     folder / "gold_park_month_news.csv"))


def gold_frames(reservations: Path, gkg: Path, news: Path) -> dict:
    res = pd.read_csv(reservations, usecols=["park_code", "month_key", "otb_complete", "camping_otb", "camping_stays"],
                      dtype={"otb_complete": "Int64", "camping_otb": "Int64", "camping_stays": "Int64"})
    g = pd.read_csv(gkg, usecols=["month_key", "records"], dtype={"records": "Int64"})
    n = pd.read_csv(news, usecols=["park_code", "month_key", "news_url"], dtype={"news_url": "Int64"})
    return dict(res_m=res, gkg_m=g, news_m=n)


def silver(args):
    """A DuckDB connection with the four Silver tables (full scale or a sample)."""
    work = Path(args.data_root) / "data" / "work" / "query_local"
    work.mkdir(parents=True, exist_ok=True)
    con = cds.connect(work)
    if args.sample_dir:
        cds.load_sample(con, Path(args.sample_dir))
        say(f"Silver from the sample {args.sample_dir}")
    else:
        cds.load_full(con, Path(args.pull), Path(args.landing), cds.load_rule(Path(args.src)))
    return con


class Data:
    """Everything the eight recomputations read: grouped counts from Silver (DuckDB), the monthly inputs of 09, and
    the recomputed park-day grid, calendar and holidays (pandas)."""

    def __init__(self, con, monthly: dict) -> None:
        t0 = time.time()
        self.pm = (monthly["pm"].merge(monthly["res_m"], on=["park_code", "month_key"], how="left")
                   .sort_values(["park_code", "month_key"], ignore_index=True))
        self.gkg_m = monthly["gkg_m"]
        self.news_m = monthly["news_m"]
        self.months = sorted(int(k) for k in self.pm["month_key"].unique())
        assert len(self.pm) == len(PARKS) * len(self.months), "the monthly inputs are not one row per park x month"
        assert sorted(self.pm["park_code"].unique()) == PARKS

        q = lambda sql: con.execute(sql).df()  # noqa: E731
        dated = "(SELECT * FROM silver_reservations WHERE start_date IS NOT NULL)"
        self.last_fy = int(con.execute("SELECT MAX(fiscal_year) FROM silver_reservations").fetchone()[0])
        self.last_published_day = date(self.last_fy, 9, 30)
        self.timed = [int(r[0]) for r in con.execute(f"""
            SELECT fiscal_year FROM {dated} GROUP BY fiscal_year
            HAVING COUNT(*) FILTER (WHERE strftime(timezone('UTC', ordered_at), '%H:%M:%S') <> '00:00:00') > 0
            ORDER BY fiscal_year""").fetchall()]
        # Grouped counts of the dated reservations (fact_reservation = the Silver rows with a stay start date)
        self.facilities = q(f"""
            SELECT park_code, year(start_date) + CASE WHEN month(start_date) >= 10 THEN 1 ELSE 0 END AS fy,
                   COUNT(DISTINCT facility_id) AS campgrounds
            FROM {dated} WHERE family = 'camping' GROUP BY ALL""")
        self.camp_before_day1 = q(f"""
            SELECT park_code, year(start_date) * 100 + month(start_date) AS month_key,
                   datediff('day', ordered_date_utc, date_trunc('month', start_date)) AS days_before_day1,
                   COUNT(*) AS n
            FROM {dated} WHERE family = 'camping' GROUP BY ALL""")
        self.camp_lead = q(f"""
            SELECT park_code, year(start_date) * 100 + month(start_date) AS month_key,
                   datediff('day', ordered_date_utc, start_date) AS lead_days,
                   CASE WHEN ordered_date_utc < date_trunc('month', start_date) THEN 1 ELSE 0 END AS is_otb,
                   COUNT(*) AS n
            FROM {dated} WHERE family = 'camping' GROUP BY ALL""")
        timed = ", ".join(str(y) for y in self.timed) or "NULL"
        self.camp_timed = q(f"""
            SELECT park_code, date_trunc('hour', timezone('UTC', ordered_at)) AS utc_hour,
                   CASE WHEN minute(timezone('UTC', ordered_at)) < 15 THEN 1 ELSE 0 END AS first_15,
                   datediff('day', ordered_date_utc, start_date) AS lead_days, COUNT(*) AS n
            FROM {dated} WHERE family = 'camping' AND fiscal_year IN ({timed}) GROUP BY ALL""")
        self.programs = q(f"""
            SELECT park_code, year(start_date) + CASE WHEN month(start_date) >= 10 THEN 1 ELSE 0 END AS fy,
                   family, facility_id, COUNT(*) AS n
            FROM {dated} GROUP BY ALL""")
        names = q("SELECT DISTINCT facility_id, facility_name FROM silver_reservations")
        assert not names["facility_id"].duplicated().any(), "a facility has two names (dim_facility needs one)"
        names = names.sort_values("facility_id", ignore_index=True)  # dim_facility: facility_key = rank of facility_id
        names["facility_key"] = np.arange(1, len(names) + 1)
        self.facility = names
        self.orders = q(f"""
            SELECT park_code, ordered_date_utc AS day, COUNT(*) AS orders,
                   COUNT(*) FILTER (WHERE family = 'camping') AS camping_orders
            FROM {dated} GROUP BY ALL""")
        stays = q(f"""
            SELECT park_code, start_date, datediff('day', start_date, end_date) AS nights, COUNT(*) AS n
            FROM {dated} WHERE family = 'camping' AND datediff('day', start_date, end_date) > 0 GROUP BY ALL""")
        # GDELT by day
        news = q("SELECT park_code, file_day AS day, SUM(url_rule) AS news_url, SUM(tone) AS tone_sum, "
                 "COUNT(tone) AS tone_n FROM silver_gdelt_matches GROUP BY ALL")
        files = q("""SELECT file_day AS day, COUNT(*) FILTER (WHERE status = 'ok') AS ok_files,
                            SUM(CASE WHEN status = 'ok' THEN rows_read ELSE 0 END) AS records
                     FROM silver_gdelt_files GROUP BY ALL""")
        hol = q("SELECT holiday_date, three_day_weekend, schedule_year FROM silver_holidays")
        stays["start_date"] = pd.to_datetime(stays["start_date"])
        say(f"grouped counts read from Silver in {time.time() - t0:.0f} s; last fiscal year {self.last_fy}, "
            f"timed fiscal years {self.timed}")

        # The park x day grid of fact_park_day: dim_park x the days of the months of dim_month
        first = date(self.months[0] // 100, self.months[0] % 100, 1)
        last_month = self.months[-1]
        y, m = divmod(last_month, 100)
        last = date(y + (m == 12), m % 12 + 1, 1) - timedelta(days=1)
        self.days = [first + timedelta(days=i) for i in range((last - first).days + 1)]

        # Site-nights: each camping stay occupies the nights start, start + 1, ..., start + nights - 1.
        # A difference array per park: +n on the first night, -n the day after the last; the running sum is the count.
        span_first = min(min(stays["start_date"]).date() if len(stays) else first, first)
        span_last = max((stays["start_date"] + pd.to_timedelta(stays["nights"], unit="D")).max().date()
                        if len(stays) else last, last) + timedelta(days=1)
        span = (span_last - span_first).days + 1
        nights_by_park = {}
        for park in PARKS:
            s = stays[stays["park_code"] == park]
            diff = np.zeros(span + 1, dtype=np.int64)
            start = np.array([(d.date() - span_first).days for d in s["start_date"]], dtype=np.int64)
            np.add.at(diff, start, s["n"].to_numpy(np.int64))
            np.add.at(diff, start + s["nights"].to_numpy(np.int64), -s["n"].to_numpy(np.int64))
            running = np.cumsum(diff)
            offset = (first - span_first).days
            nights_by_park[park] = running[offset:offset + len(self.days)]

        news["day"] = pd.to_datetime(news["day"]).dt.date
        files["day"] = pd.to_datetime(files["day"]).dt.date
        ok_days = set(files.loc[files["ok_files"] > 0, "day"])
        self.records_day = {d: int(r) for d, r in zip(files["day"], files["records"])}  # a day with any file row
        news_map = {(p, d): (int(u), float(t), int(c)) for p, d, u, t, c in
                    zip(news["park_code"], news["day"], news["news_url"], news["tone_sum"], news["tone_n"])}
        rows = []
        for park in PARKS:
            for i, d in enumerate(self.days):
                published = d <= self.last_published_day
                u = news_map.get((park, d))
                rows.append((park, d, int(nights_by_park[park][i]) if published else None,
                             (u[0] if u else 0) if d in ok_days else None))
        self.park_day = pd.DataFrame(rows, columns=["park_code", "day", "camping_site_nights", "news_url"])
        for c in ["camping_site_nights", "news_url"]:
            self.park_day[c] = pd.array(self.park_day[c], dtype="Int64")
        # Mean tone per park-day over every match of the day (fact_news_match.tone; non-additive)
        self.tone_day = {(p, d): t / c for (p, d), (_, t, c) in news_map.items() if c > 0}

        # dim_date's holiday columns: 1 on a holiday, 0 on another day of a year the OPM tables cover, else NULL
        hol["holiday_date"] = pd.to_datetime(hol["holiday_date"]).dt.date
        self.holiday_tdw = {d: int(t) for d, t in zip(hol["holiday_date"], hol["three_day_weekend"])}
        self.covered_years = {int(y) for y in hol["schedule_year"]}
        self.orders["day"] = pd.to_datetime(self.orders["day"]).dt.date
        say(f"park-day grid: {len(self.park_day):,} rows ({len(PARKS)} parks x {len(self.days):,} days), "
            f"{int(self.park_day['camping_site_nights'].sum()):,} camping site-nights to {self.last_published_day}, "
            f"{int(self.park_day['news_url'].sum()):,} URL-rule matches; built in {time.time() - t0:.0f} s")

    def is_holiday(self, d):
        return 1 if d in self.holiday_tdw else (0 if d.year in self.covered_years else None)

    def three_day_weekend(self, d):
        return self.holiday_tdw[d] if d in self.holiday_tdw else (0 if d.year in self.covered_years else None)


# ---------------------------------------------------------------------------------------------------------------
# The recomputations. Each returns the result with unrounded doubles; rounding is applied by finalize().

def q01_fiscal_year_recovery(D: Data) -> pd.DataFrame:
    pm = D.pm.merge(D.news_m, on=["park_code", "month_key"], how="left")
    pm["fy"] = pm["month_key"].map(fiscal_year_of_key)
    gkg = D.gkg_m.copy()
    gkg["fy"] = gkg["month_key"].map(fiscal_year_of_key)
    records = {fy: int(g["records"].sum()) for fy, g in gkg.groupby("fy")}  # once per fiscal year, never per park
    pdays = D.park_day.copy()
    pdays["fy"] = [fiscal_year(d) for d in pdays["day"]]
    nights = pdays.groupby(["park_code", "fy"])["camping_site_nights"].sum(min_count=1)
    campgrounds = {(p, int(fy)): int(n) for p, fy, n in
                   zip(D.facilities["park_code"], D.facilities["fy"], D.facilities["campgrounds"])}
    rows = []
    for (park, fy), g in pm.groupby(["park_code", "fy"]):
        if not 2016 <= fy <= 2025:
            continue
        news_url = g["news_url"].sum(min_count=1)
        rec = records.get(fy)
        rows.append(dict(park_code=park, fiscal_year=int(fy), visitors=int(g["visitors"].sum()),
                         camping_stays=g["camping_stays"].sum(min_count=1),
                         site_nights=nights.get((park, fy), pd.NA), campgrounds=campgrounds.get((park, int(fy)), 0),
                         ppm=(1e6 * float(news_url)) / rec if rec and not is_null(news_url) else np.nan,
                         closed_months=int((g["visitors"] == 0).sum()), complete_months=int(g["otb_complete"].sum())))
    t = pd.DataFrame(rows).sort_values(["park_code", "fiscal_year"], ignore_index=True)
    out = []
    for park, g in t.groupby("park_code"):
        base = g[g["fiscal_year"] == 2019]

        def index(col, value):
            b = base[col].iloc[0] if len(base) else np.nan
            if is_null(b) or is_null(value) or float(b) == 0:
                return np.nan
            return (100 * float(value)) / float(b)

        previous = None
        for r in g.itertuples(index=False):
            yoy = (100 * float(r.visitors - previous)) / float(previous) if previous not in (None, 0) else np.nan
            out.append(dict(park_code=park, fiscal_year=r.fiscal_year, visitors=r.visitors, visitors_yoy_pct=yoy,
                            visitors_index=index("visitors", r.visitors), camping_stays=r.camping_stays,
                            stays_index=index("camping_stays", r.camping_stays), site_nights=r.site_nights,
                            site_nights_index=index("site_nights", r.site_nights), campgrounds=r.campgrounds,
                            news_url_per_million=r.ppm, news_index=index("ppm", r.ppm),
                            closed_months=r.closed_months, complete_months=r.complete_months))
            previous = r.visitors
    return pd.DataFrame(out)


def q02_otb_lead_times(D: Data) -> pd.DataFrame:
    h = D.camp_before_day1
    grid = D.pm[["park_code", "month_key", "visitors", "otb_complete", "camping_otb"]].copy()
    grid["month"] = grid["month_key"] % 100
    in_closure = lambda k: CLOSURE[0] <= k <= CLOSURE[1]  # noqa: E731
    out = []
    for cutoff in CUTOFFS:
        booked = h[h["days_before_day1"] > cutoff].groupby(["park_code", "month_key"])["n"].sum()
        for park in PARKS:
            g = grid[grid["park_code"] == park].sort_values("month_key", ignore_index=True)
            otb_k = np.array([float(booked.get((park, int(k)), 0)) / 1e3 for k in g["month_key"]])
            day1_k = np.array([float(v) / 1e3 if not is_null(v) else np.nan for v in g["camping_otb"]])
            visitors = [None if is_null(v) else int(v) for v in g["visitors"]]
            complete = [None if is_null(v) else int(v) for v in g["otb_complete"]]
            keys = [int(k) for k in g["month_key"]]
            rows = []
            for i, k in enumerate(keys):  # the grid has every month, so 12 rows back = 12 months back
                if complete[i] != 1 or in_closure(k) or visitors[i] is None or visitors[i] <= 0:
                    continue
                j = i - 12
                ly_ok = (j >= 0 and complete[j] == 1 and visitors[j] is not None and visitors[j] > 0
                         and not in_closure(keys[j]))
                rows.append(dict(month=k % 100, lv=math.log(visitors[i]), otb=otb_k[i], day1=day1_k[i],
                                 v_ly=math.log(visitors[i]) - math.log(visitors[j]) if ly_ok else np.nan,
                                 o_ly=otb_k[i] - otb_k[j] if ly_ok else np.nan))
            s = pd.DataFrame(rows)
            if s.empty:
                continue
            s["v_u"] = s["lv"] - s.groupby("month")["lv"].transform("mean")
            s["o_u"] = s["otb"] - s.groupby("month")["otb"].transform("mean")
            day1_sum = s["day1"].sum()
            out.append(dict(park_code=park, days_before_day1=cutoff,
                            share_of_day1_book=float(s["otb"].sum()) / day1_sum if day1_sum else np.nan,
                            months=len(s), corr_raw=corr(s["lv"], s["otb"]), corr_vs_usual_month=corr(s["v_u"], s["o_u"]),
                            months_vs_last_year=int(s["v_ly"].notna().sum()), corr_vs_last_year=corr(s["v_ly"], s["o_ly"])))
    return pd.DataFrame(out).sort_values(["park_code", "days_before_day1"], ignore_index=True)


def q03_release_rush(D: Data) -> pd.DataFrame:
    t = D.camp_timed.copy()
    # The order instant in Pacific time (with daylight saving): Pacific offsets are whole hours, so the UTC hour
    # maps to one Pacific day and hour, and the minute (first 15 minutes or not) is the same on both clocks
    local = pd.to_datetime(t["utc_hour"]).dt.tz_localize("UTC").dt.tz_convert("America/Los_Angeles")
    t["day"] = local.dt.day
    t["hour"] = local.dt.hour
    out = []
    for park, g in t.groupby("park_code"):
        total = int(g["n"].sum())
        cells = (g.groupby(["day", "hour"])["n"].sum().reset_index()
                 .sort_values(["n", "day", "hour"], ascending=[False, True, True], ignore_index=True))
        by_hour = (g.groupby("hour")["n"].sum().reset_index()
                   .sort_values(["n", "hour"], ascending=[False, True], ignore_index=True))
        top, top_hour = cells.iloc[0], int(by_hour.iloc[0]["hour"])
        second = int(cells.iloc[1]["n"]) if len(cells) > 1 else None
        in_cell = (g["day"] == top["day"]) & (g["hour"] == top["hour"]) & (g["first_15"] == 1)
        leads = {}
        for label, mask in [("top", g["hour"] == top_hour), ("other", g["hour"] != top_hour)]:
            hist = g[mask].groupby("lead_days")["n"].sum().sort_index()
            leads[label] = percentile(hist.index.to_numpy(), hist.to_numpy(), 0.5)
        out.append(dict(park_code=park, timed_camping_reservations=total, busiest_hour_pt=top_hour,
                        busiest_hour_pct=(100 * int(by_hour.iloc[0]["n"])) / total,
                        busiest_cell_day_of_month=int(top["day"]), busiest_cell_hour_pt=int(top["hour"]),
                        busiest_cell_pct=(100 * int(top["n"])) / total,
                        busiest_cell_first_15min_pct=(100 * int(g.loc[in_cell, "n"].sum())) / total,
                        second_cell_pct=(100 * second) / total if second is not None else np.nan,
                        median_lead_days_busiest_hour=leads["top"], median_lead_days_other_hours=leads["other"],
                        _cell=int(top["n"])))
    return pd.DataFrame(out).sort_values("park_code", ignore_index=True)


def q04_lead_time_percentiles(D: Data) -> pd.DataFrame:
    complete = {(p, int(k)) for p, k, c in zip(D.pm["park_code"], D.pm["month_key"], D.pm["otb_complete"])
                if not is_null(c) and int(c) == 1}
    h = D.camp_lead[[(p, int(k)) in complete for p, k in zip(D.camp_lead["park_code"], D.camp_lead["month_key"])]].copy()
    h["fy"] = h["month_key"].map(fiscal_year_of_key)
    out = []
    for (park, fy), g in h.groupby(["park_code", "fy"]):
        hist = g.groupby("lead_days")["n"].sum().sort_index()
        values, counts = hist.index.to_numpy(), hist.to_numpy()
        n = int(counts.sum())
        out.append(dict(park_code=park, fiscal_year=int(fy), camping_stays=n,
                        p10_lead_days=percentile(values, counts, 0.10), p25_lead_days=percentile(values, counts, 0.25),
                        median_lead_days=percentile(values, counts, 0.50), p75_lead_days=percentile(values, counts, 0.75),
                        p90_lead_days=percentile(values, counts, 0.90),
                        share_on_books_day1=int(g.loc[g["is_otb"] == 1, "n"].sum()) / n,
                        share_booked_within_7_days=int(g.loc[g["lead_days"] <= 7, "n"].sum()) / n,
                        share_booked_120_days_plus=int(g.loc[g["lead_days"] >= 120, "n"].sum()) / n))
    return pd.DataFrame(out).sort_values(["park_code", "fiscal_year"], ignore_index=True)


FAMILIES = ["camping", "lottery", "permit", "entry_ticket", "activity_pass"]


def q05_program_mix(D: Data) -> pd.DataFrame:
    pm = D.pm.copy()
    pm["fy"] = pm["month_key"].map(fiscal_year_of_key)  # the fiscal year of the first day of the month
    visits = {(p, fy): (int(g["visitors"].sum()), len(g)) for (p, fy), g in pm.groupby(["park_code", "fy"])}
    prog = D.programs.merge(D.facility, on="facility_id", how="left")
    out = []
    for park in PARKS:
        previous = None
        for fy in sorted(fy for (p, fy), (_, months) in visits.items() if p == park and months == 12 and fy <= 2025):
            g = prog[(prog["park_code"] == park) & (prog["fy"] == fy)]
            if g.empty:
                continue  # the inner join to the reservations drops a year without any
            total = int(g["n"].sum())
            fam = {f: int(g.loc[g["family"] == f, "n"].sum()) for f in FAMILIES}
            nc = (g[g["family"] != "camping"].groupby(["facility_key", "facility_name"])["n"].sum().reset_index()
                  .sort_values(["n", "facility_key"], ascending=[False, True], ignore_index=True))
            v = visits[(park, fy)][0]
            now = (v, total, fam["camping"])

            def change(i):
                if previous is None or previous[i] == 0:
                    return np.nan
                return (100 * float(now[i] - previous[i])) / float(previous[i])

            out.append(dict(park_code=park, fiscal_year=int(fy), visitors=v, all_reservations=total, **fam,
                            other_programs=total - sum(fam.values()),
                            non_camping_pct=(100 * float(total - fam["camping"])) / total if total else np.nan,
                            reservations_per_1000_visits=(1000 * float(total)) / v if v else np.nan,
                            camping_per_1000_visits=(1000 * float(fam["camping"])) / v if v else np.nan,
                            visitors_change_pct=change(0), reservations_change_pct=change(1), camping_change_pct=change(2),
                            top_non_camping_program=nc.iloc[0]["facility_name"] if len(nc) else None,
                            top_non_camping_reservations=int(nc.iloc[0]["n"]) if len(nc) else pd.NA))
            previous = now
    return pd.DataFrame(out)


def q06_news_spike_bookings(D: Data) -> pd.DataFrame:
    orders = {(p, d): (int(a), int(c)) for p, d, a, c in
              zip(D.orders["park_code"], D.orders["day"], D.orders["orders"], D.orders["camping_orders"])}
    first, last = date(2015, 4, 1), date(2024, 12, 31)
    out = []
    for park in PARKS:
        g = D.park_day[D.park_day["park_code"] == park].sort_values("day", ignore_index=True)
        days = list(g["day"])
        n = len(days)
        news = [None if is_null(v) else int(v) for v in g["news_url"]]
        ppm = np.array([(1e6 * news[i]) / D.records_day[d] if news[i] is not None and D.records_day.get(d) else np.nan
                        for i, d in enumerate(days)])
        all_o = [orders.get((park, d), (0, 0))[0] for d in days]
        camp_o = [orders.get((park, d), (0, 0))[1] for d in days]
        above = np.zeros(n, dtype=int)
        for i in range(n):  # the 28 days before: mean, sample standard deviation and count of the news days
            w = ppm[max(0, i - 28):i]
            w = w[~np.isnan(w)]
            if len(w) >= 21 and news[i] is not None and news[i] >= 10 and not np.isnan(ppm[i]):
                sd = float(np.std(w, ddof=1)) if len(w) >= 2 else np.nan
                if sd > 0 and ppm[i] >= float(np.mean(w)) + 4 * sd:
                    above[i] = 1
        rows = []
        for i, d in enumerate(days):
            before7 = above[max(0, i - 7):i]
            around = above[max(0, i - 7):i + 8]
            if above[i] == 1 and (len(before7) == 0 or before7.max() == 0):
                cls = "spike"
            elif around.max() == 0:
                cls = "ordinary"
            else:
                continue
            if not first <= d <= last:
                continue
            tone = D.tone_day.get((park, d), np.nan)
            for response, o in [("all reservations", all_o), ("camping reservations", camp_o)]:
                b = sum(o[max(0, i - 7):i]) if i > 0 else None
                a = sum(o[i + 1:i + 8]) if i < n - 1 else None
                ratio = a / b if b is not None and b >= 20 and a is not None else np.nan
                rows.append((response, cls, tone, ratio))
        r = pd.DataFrame(rows, columns=["response", "cls", "tone", "ratio"])
        for response in ["all reservations", "camping reservations"]:
            stats = {}
            for cls in ["spike", "ordinary"]:
                s = r[(r["response"] == response) & (r["cls"] == cls)]
                if s.empty:
                    continue
                valid = s[s["ratio"].notna()]
                tones = valid["tone"].dropna()
                stats[cls] = dict(n=len(valid), tone=float(tones.mean()) if len(tones) else np.nan,
                                  median=percentile_of(valid["ratio"], 0.5),
                                  up=float((valid["ratio"] > 1).sum()) / len(valid) if len(valid) else np.nan)
            if "spike" not in stats or "ordinary" not in stats or stats["spike"]["n"] == 0:
                continue
            s, o = stats["spike"], stats["ordinary"]
            se = 100 * math.sqrt((o["up"] * (1 - o["up"])) / s["n"]) if not np.isnan(o["up"]) else np.nan
            out.append(dict(park_code=park, response=response, spike_days=s["n"], ordinary_days=o["n"],
                            spike_avg_tone=s["tone"], ordinary_avg_tone=o["tone"], spike_median_ratio=s["median"],
                            ordinary_median_ratio=o["median"], spike_pct_up=100 * s["up"],
                            ordinary_pct_up=100 * o["up"], se_pct_up=se))
    if not out:
        return pd.DataFrame(columns=SPECS["q06_news_spike_bookings"]["columns"])
    return pd.DataFrame(out).sort_values(["park_code", "response"], ignore_index=True)


def q07_signal_comparison(D: Data) -> pd.DataFrame:
    pd_ = D.park_day.copy()
    pd_["month_key"] = [d.year * 100 + d.month for d in pd_["day"]]
    monthly = pd_.groupby(["park_code", "month_key"]).agg(
        site=("camping_site_nights", lambda s: s.sum(min_count=1)),
        news=("news_url", lambda s: s.sum(min_count=1))).reset_index()
    x = D.pm.merge(monthly, on=["park_code", "month_key"]).merge(D.gkg_m, on="month_key")
    x = x.sort_values(["park_code", "month_key"], ignore_index=True)
    x["ppm"] = [(1e6 * float(u)) / float(r) if not is_null(u) and not is_null(r) and r != 0 else np.nan
                for u, r in zip(x["news"], x["records"])]
    x["search"] = [np.nan if is_null(v) else float(v) for v in x["search_index"]]
    x["ppm_prev"] = x.groupby("park_code")["ppm"].shift(1)       # every month is present: 1 row back = 1 month back
    x["search_prev"] = x.groupby("park_code")["search"].shift(1)
    keep = [(not is_null(c) and int(c) == 1) and not CLOSURE[0] <= k <= CLOSURE[1] and not is_null(v) and v > 0
            and not np.isnan(p) and not np.isnan(pp)
            for c, k, v, p, pp in zip(x["otb_complete"], x["month_key"], x["visitors"], x["ppm"], x["ppm_prev"])]
    s = x[keep].copy()
    s["month"] = s["month_key"] % 100
    s["lv"] = [math.log(int(v)) for v in s["visitors"]]
    s["otb"] = [float(v) / 1e3 for v in s["camping_otb"]]
    s["site_k"] = [float(v) / 1e3 if not is_null(v) else np.nan for v in s["site"]]
    for c in ["lv", "otb", "ppm_prev", "search_prev", "site_k", "ppm"]:
        s[f"{c}_d"] = s[c] - s.groupby(["park_code", "month"])[c].transform("mean")
    out = []
    for park, g in s.groupby("park_code"):
        y, b, nprev = g["lv_d"].to_numpy(), g["otb_d"].to_numpy(), g["ppm_prev_d"].to_numpy()
        r_b = corr(y, b)
        # What last month's news adds to bookings: the gain in R^2 from a second least-squares fit (two fits here;
        # the query uses the equivalent squared semi-partial correlation)
        if np.isnan(r_b) or len(y) < 3 or np.all(nprev == nprev[0]):
            added = np.nan
        else:
            added = r2_ols(y, [b, nprev]) - r2_ols(y, [b])
        out.append(dict(park_code=park, months=len(g), corr_bookings_day1=r_b,
                        corr_news_prev_month=corr(y, nprev), corr_search_prev_month=corr(y, g["search_prev_d"]),
                        corr_site_nights_same_month=corr(y, g["site_k_d"]), corr_news_same_month=corr(y, g["ppm_d"]),
                        r2_bookings=r_b ** 2 if not np.isnan(r_b) else np.nan, r2_added_by_news=added))
    return pd.DataFrame(out).sort_values("park_code", ignore_index=True)


def q08_holiday_night_occupancy(D: Data) -> pd.DataFrame:
    rows = []
    for park, sn_col, d in zip(D.park_day["park_code"], D.park_day["camping_site_nights"], D.park_day["day"]):
        if is_null(sn_col):
            continue
        nxt = d + timedelta(days=1)
        nh, ntdw, h = D.is_holiday(nxt), D.three_day_weekend(nxt), D.is_holiday(d)
        weekday = d.weekday()  # Monday 0 ... Friday 4, Saturday 5, Sunday 6
        if nh == 1 and ntdw == 1:
            kind = "3 night before a long-weekend holiday"
        elif nh == 1:
            kind = "4 night before a midweek holiday"
        elif weekday in (4, 5):
            kind = "2 Fri or Sat night"
        elif h == 1:
            kind = "5 night of a holiday"
        else:
            kind = "1 Sun-Thu night"
        rows.append((park, d.year * 100 + d.month, "Jun-Aug" if d.month in (6, 7, 8) else "Sep-May", kind, int(sn_col)))
    x = pd.DataFrame(rows, columns=["park_code", "month_key", "season", "night_type", "site_nights"])
    base = x[x["night_type"] == "1 Sun-Thu night"].groupby(["park_code", "month_key"])["site_nights"].mean()
    base = base[base >= 20].rename("base").reset_index()
    x = x.merge(base, on=["park_code", "month_key"])
    x["uplift"] = x["site_nights"] / x["base"]
    out = []
    for (park, season, kind), g in x.groupby(["park_code", "season", "night_type"]):
        u = g["uplift"].to_numpy()
        out.append(dict(park_code=park, season=season, night_type=kind, nights=len(g),
                        avg_site_nights=float(g["site_nights"].mean()),
                        pooled_uplift=float(g["site_nights"].sum()) / float(g["base"].sum()),
                        median_uplift=percentile_of(u, 0.5), p10_uplift=percentile_of(u, 0.1),
                        p90_uplift=percentile_of(u, 0.9)))
    return pd.DataFrame(out).sort_values(["park_code", "season", "night_type"], ignore_index=True)


RECOMPUTE = {name: globals()[name] for name in SPECS}


# ---------------------------------------------------------------------------------------------------------------
# Rounding, writing, reading, comparing

def finalize(name: str, raw: pd.DataFrame) -> pd.DataFrame:
    """The result as the query returns it: the columns in order, integers as Int64, rounded doubles."""
    spec = SPECS[name]
    df = raw.reindex(columns=spec["columns"]).copy()
    for c in spec["columns"]:
        if c in spec["ints"]:
            df[c] = pd.array([None if is_null(v) else int(v) for v in df[c]], dtype="Int64")
        elif c in spec["text"]:
            df[c] = [None if is_null(v) else str(v) for v in df[c]]
        elif c in spec["digits"]:
            df[c] = [spark_round(v, spec["digits"][c]) for v in df[c]]
        else:
            df[c] = [np.nan if is_null(v) else float(v) for v in df[c]]
    return df


def recompute_all(args) -> tuple[dict, dict, Data]:
    """{name: (final result, unrounded result)} for the eight queries."""
    t0 = time.time()
    con = silver(args)
    monthly = monthly_sample(Path(args.sample_dir)) if args.sample_dir else monthly_full(Path(args.landing))
    D = Data(con, monthly)
    con.close()
    final, raw = {}, {}
    for name, fn in RECOMPUTE.items():
        t1 = time.time()
        raw[name] = fn(D)
        final[name] = finalize(name, raw[name])
        say(f"{name}: {len(final[name])} rows x {len(final[name].columns)} columns recomputed in {time.time() - t1:.1f} s")
    say(f"recomputation: {time.time() - t0:.0f} s")
    return final, raw, D


def check_query_files() -> list[str]:
    """The query files of databricks/queries must be exactly the eight recomputed here."""
    files = sorted(p.stem for p in QUERY_DIR.glob("*.sql"))
    missing, extra = sorted(set(SPECS) - set(files)), sorted(set(files) - set(SPECS))
    problems = []
    if missing:
        problems.append(f"no query file for {missing}")
    if extra:
        problems.append(f"query files without a recomputation here: {extra}")
    return problems


def read_results(path: Path) -> dict[str, pd.DataFrame | None]:
    """The exported CSV files as text (an empty field is NULL), from a folder or a zip; None for a missing file."""
    out = {}
    if path.suffix.lower() == ".zip":
        with zipfile.ZipFile(path) as z:
            members = {Path(m).name: m for m in z.namelist() if m.lower().endswith(".csv")}
            for name in SPECS:
                m = members.get(f"{name}.csv")
                out[name] = (pd.read_csv(io.BytesIO(z.read(m)), dtype=str, keep_default_na=False)
                             if m else None)
            extra = sorted(set(members) - {f"{n}.csv" for n in SPECS})
    else:
        for name in SPECS:
            f = path / f"{name}.csv"
            out[name] = pd.read_csv(f, dtype=str, keep_default_na=False) if f.is_file() else None
        extra = sorted(p.name for p in path.glob("*.csv") if p.stem not in SPECS)
    if extra:
        say(f"files not compared (no recomputation): {extra}")
    return out


INTEGER_TEXT = re.compile(r"-?[0-9]+")


def compare_one(name: str, got: pd.DataFrame | None, want: pd.DataFrame, raw: pd.DataFrame) -> tuple[bool, str]:
    spec = SPECS[name]
    if got is None:
        return False, "file missing"
    if list(got.columns) != spec["columns"]:
        return False, f"columns {list(got.columns)}, expected {spec['columns']}"
    keys = spec["keys"]

    def key_of(row):
        return tuple(int(row[k]) if k in spec["ints"] else str(row[k]) for k in keys)

    if any(not INTEGER_TEXT.fullmatch(v) for k in keys if k in spec["ints"] for v in got[k]):
        return False, "a key column holds a value that is not a whole number"
    got_keys = [key_of(r) for _, r in got.iterrows()]
    want_keys = [key_of(r) for _, r in want.iterrows()]
    if len(set(got_keys)) != len(got_keys):
        return False, "a key repeats in the file"
    if set(got_keys) != set(want_keys):
        only_file = sorted(set(got_keys) - set(want_keys))[:5]
        only_here = sorted(set(want_keys) - set(got_keys))[:5]
        return False, (f"keys differ: {len(got)} rows in the file, {len(want)} recomputed; "
                       f"only in the file {only_file}, only here {only_here}")
    g = dict(zip(got_keys, got.to_dict("records")))
    w = dict(zip(want_keys, want.to_dict("records")))
    u = dict(zip(want_keys, raw.reindex(columns=spec["columns"]).to_dict("records")))
    problems, ties, worst, cells = [], 0, 0.0, 0
    for c in spec["columns"]:
        if c in keys:
            continue
        bad = 0
        for k in want_keys:
            text, value = g[k][c], w[k][c]
            cells += 1
            if text == "" or is_null(value):
                if not (text == "" and is_null(value)):
                    bad += 1
                continue
            if c in spec["ints"]:
                if not INTEGER_TEXT.fullmatch(text) or int(text) != int(value):
                    bad += 1
            elif c in spec["text"]:
                if text != value:
                    bad += 1
            else:
                try:
                    a = float(text)
                except ValueError:
                    bad += 1
                    continue
                b = float(value)
                diff = abs(a - b)
                scale = max(abs(a), abs(b))
                if diff <= REL * scale:
                    worst = max(worst, diff / scale if scale else 0.0)
                    continue
                d = spec["digits"].get(c)
                unrounded = u[k][c]
                if d is not None and not is_null(unrounded):
                    unit = 10.0 ** -d
                    scaled = abs(float(unrounded)) * 10 ** d
                    on_midpoint = abs(scaled - (math.floor(scaled) + 0.5)) <= REL * max(1.0, scaled)
                    if abs(diff - unit) <= REL * max(1.0, scale) and on_midpoint:
                        ties += 1
                        continue
                bad += 1
        if bad:
            problems.append(f"{c}: {bad} cells differ")
    detail = (f"{len(want_keys)} rows x {len(spec['columns']) - len(keys)} columns ({cells} cells), "
              f"largest relative difference of a double {worst:.2g}" + (f", {ties} rounding ties" if ties else ""))
    if problems:
        return False, detail + "; " + "; ".join(problems)
    return True, detail


def write_csv(path: Path, df: pd.DataFrame) -> None:
    df.to_csv(path, index=False, lineterminator="\n")


def inside(path: Path, folder: Path) -> bool:
    return path.resolve().is_relative_to(folder.resolve())


# ---------------------------------------------------------------------------------------------------------------
# Modes

def mode_expect(args) -> int:
    allowed = Path(args.data_root) / "data" / "work" / "query_local"
    out = Path(args.out_dir or allowed / ("expect_sample" if args.sample_dir else "expect"))
    if not inside(out, allowed):
        say(f"REFUSED: --out-dir {out} is not inside {allowed} (git-ignored). Nothing was computed.")
        return 1
    problems = check_query_files()
    for p in problems:
        say(f"WARNING: {p}")
    final, raw, D = recompute_all(args)
    out.mkdir(parents=True, exist_ok=True)
    pd.set_option("display.width", 250)
    pd.set_option("display.max_columns", 30)
    pd.set_option("display.max_rows", 300)
    for name, df in final.items():
        write_csv(out / f"{name}.csv", df)
        say(f"\n== {name}: {len(df)} rows x {len(df.columns)} columns -> {out / (name + '.csv')}")
        say(df.to_string(index=False))
    q3 = raw["q03_release_rush"]
    yose = q3[q3["park_code"] == "YOSE"]
    if len(yose):
        r = yose.iloc[0]
        say(f"\nYOSE busiest hour of the month: day {int(r['busiest_cell_day_of_month'])} at "
            f"{int(r['busiest_cell_hour_pt']):02d}:00-{int(r['busiest_cell_hour_pt']):02d}:59 PT, {int(r['_cell']):,} of "
            f"{int(r['timed_camping_reservations']):,} timed camping reservations = "
            f"{r['_cell'] / r['timed_camping_reservations']:.4f}")
    say(f"\nRESULT: {len(final)} results written to {out}" + (" (sample: synthetic visits)" if args.sample_dir else ""))
    return 0 if not problems else 1


def mode_compare(args) -> int:
    results = Path(args.results)
    assert results.exists(), f"not found: {results}"
    problems = check_query_files()
    for p in problems:
        say(f"WARNING: {p}")
    got = read_results(results)
    final, raw, _ = recompute_all(args)
    say(f"\nCompare {results} with the recomputation" + (f" from the sample {args.sample_dir}" if args.sample_dir else
                                                         " at full scale") + ":")
    failed = []
    for name in SPECS:
        ok, detail = compare_one(name, got[name], final[name], raw[name])
        say(f"  {'PASS' if ok else 'FAIL'} {name}: {detail}")
        if not ok:
            failed.append(name)
    if failed or problems:
        say(f"RESULT: {len(failed)} of {len(SPECS)} query results differ: {failed}" + (f"; {problems}" if problems else ""))
        return 1
    say(f"RESULT: the {len(SPECS)} query results match the recomputation")
    return 0


YELL_FLOOD = (202206, 202210)  # the months of YELL's 2022 flood closure, left out in the sensitivity of mode extras


def mode_extras(args) -> int:
    """Two figures that docs/queries.md cites next to the results but that no query returns, from the same
    recomputation at full scale. Prints aggregates only and writes nothing."""
    if args.sample_dir:
        say("REFUSED: extras runs at full scale only (the sample has synthetic visits). Nothing was computed.")
        return 1
    con = silver(args)
    D = Data(con, monthly_full(Path(args.landing)))
    con.close()
    problems = []

    # 1. Camping stays at the campgrounds that already had camping stays in FY2019 (fiscal year of the stay start,
    #    as in q01), against all campgrounds. The totals must equal q01's camping_stays.
    q1 = finalize("q01_fiscal_year_recovery", q01_fiscal_year_recovery(D))
    camp = D.programs[(D.programs["family"] == "camping") & D.programs["fy"].between(2016, 2025)]
    say("\n1. Camping stays FY2019 -> FY2025 at all campgrounds and at the campgrounds with camping stays in FY2019"
        " (index: FY2019 = 100)")
    for park, g in camp.groupby("park_code"):
        by = g.groupby(["facility_id", "fy"])["n"].sum().unstack(fill_value=0)
        if 2019 not in by.columns or 2025 not in by.columns or by[2019].sum() == 0:
            missing = " and ".join(f"FY{y}" for y in (2019, 2025) if y not in by.columns or by[y].sum() == 0)
            say(f"  {park}: no camping stays in {missing}, so no index")
            continue
        old = by[by[2019] > 0]
        t19, t25, o19, o25 = (int(x) for x in (by[2019].sum(), by[2025].sum(), old[2019].sum(), old[2025].sum()))
        q = q1[q1["park_code"] == park].set_index("fiscal_year")["camping_stays"]
        if (t19, t25) != (int(q[2019]), int(q[2025])):
            problems.append(f"{park}: totals {t19:,} / {t25:,} differ from q01's camping_stays {q[2019]} / {q[2025]}")
        share = (f"; the other campgrounds hold {t25 - o25:,} stays, {100 * (t25 - o25) / (t25 - t19):.0f}% of the"
                 f" increase" if t25 > t19 else "")
        say(f"  {park}: campgrounds {len(old)} in FY2019, {int((by[2025] > 0).sum())} in FY2025; all campgrounds"
            f" {t19:,} -> {t25:,} (index {100 * t25 / t19:.1f}); the FY2019 campgrounds {o19:,} -> {o25:,}"
            f" (index {100 * o25 / o19:.1f}){share}")

    # 2. q02 and q07 for YELL without its five flood months (taken out of the sample as otb_complete = 0)
    flood = (D.pm["park_code"] == "YELL") & D.pm["month_key"].between(*YELL_FLOOD)
    D.pm.loc[flood, "otb_complete"] = 0
    q2 = finalize("q02_otb_lead_times", q02_otb_lead_times(D))
    q7 = finalize("q07_signal_comparison", q07_signal_comparison(D))
    say(f"\n2. YELL without the {int(flood.sum())} flood months {YELL_FLOOD[0]}..{YELL_FLOOD[1]}:")
    say(q2[q2["park_code"] == "YELL"][["days_before_day1", "months", "corr_vs_usual_month"]].to_string(index=False))
    say(q7[q7["park_code"] == "YELL"].to_string(index=False))
    for p in problems:
        say(f"PROBLEM: {p}")
    say("\nRESULT: extras computed" if not problems else f"\nRESULT: {len(problems)} problems")
    return 0 if not problems else 1


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("mode", choices=["expect", "compare", "extras"])
    ap.add_argument("--data-root", default=str(ROOT),
                    help="the repository whose git-ignored data/work holds the private pull (default: this one)")
    ap.add_argument("--pull", help="the RIDB pull folder (default: <data-root>/data/work/landing/ridb_reservations)")
    ap.add_argument("--landing", default=str(ROOT / "data" / "landing"))
    ap.add_argument("--src", default=str(ROOT / "src"), help="the folder with gdelt_url_rule.py")
    ap.add_argument("--sample-dir", help="recompute from the CSV stand-ins of this sample instead of the full data")
    ap.add_argument("--out-dir", help="expect: the folder for the result CSVs, inside <data-root>/data/work/query_local")
    ap.add_argument("--results", help="compare: the folder with the exported CSV files, or queries.zip")
    args = ap.parse_args()
    args.pull = args.pull or str(Path(args.data_root) / "data" / "work" / "landing" / "ridb_reservations")
    csv.field_size_limit(2**31 - 1)  # a GDELT field may be longer than the default limit
    if args.mode == "extras":
        return mode_extras(args)
    if args.mode == "expect":
        return mode_expect(args)
    assert args.results, "compare needs --results"
    return mode_compare(args)


if __name__ == "__main__":
    sys.exit(main())
