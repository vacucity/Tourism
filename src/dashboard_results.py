"""Compare the ten dataset results of the dashboard with the committed files and the recorded totals.

Used by `tests/check_dashboard.py compare` on the CSV files that notebook 12_dashboard_check exports, and by
notebook 12 itself before it writes them. Every result is read as text (`pd.read_csv` with `dtype=str`), as a
downloaded CSV file is, so both places compare the same thing. Numbers are equal when their text is equal or when
they differ by at most 1e-9 relative (or 1e-12 absolute, near zero); an empty field (NULL) equals only an empty
field.

Expected values:
- `docs/star_runs/fact_park_day.csv` (the export of 10_detail_star, equal to a recomputation in all 20,090 rows):
  park_days, the day level of stays and news matches in the grain ladder, every cell of site_nights_daily;
- `docs/week8/a2_inputs/a2_inputs_park_month.csv`: visits and every cell of park_month;
- `docs/star_runs/queries/q02_*.csv`, `q03_*.csv`, `q07_*.csv` (11_queries on Databricks, 2026-12-02): every cell
  of the three reused queries, and the park totals and busiest-hour shares of hour_of_day_pt;
- the primary rows of `docs/week8/a2_inputs/a2_forecast_summary.csv` and `docs/week8/news_inputs/
  news_forecast_summary.csv` (the exports of the run-once tests 06 and 08): every cell of forecast_tests, the MAPEs
  rounded half up to 2 decimals; the parks where R is lower, 3 and 2, are those of docs/week8/a2_part2_result.md
  and news_test_result.md;
- the totals below, copied from DESIGN in `tests/check_detail_star.py` (lines 111-134; that module imports duckdb,
  so it is not imported here). The Databricks run of 10 printed the same row counts (the bullet on 10 under
  "On Databricks" in `docs/star_schema.md`), and the run of 09 printed 5, 132, 660, 660, 132 and 660
  (`docs/star_runs/09_star_schema.html`).
"""

from __future__ import annotations

import io
import math
import zipfile
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import pandas as pd

import dashboard_build as db

ROOT = db.ROOT
REL = 1e-9
MIN_HOUR_COUNT = 10  # smallest park x Pacific hour count the dashboard may show (privacy)
FACT_PARK_DAY = Path("docs/star_runs/fact_park_day.csv")
PARK_MONTH = Path("docs/week8/a2_inputs/a2_inputs_park_month.csv")
QUERY_RESULTS = Path("docs/star_runs/queries")
FORECAST_SUMMARIES = {"bookings": Path("docs/week8/a2_inputs/a2_forecast_summary.csv"),
                      "news": Path("docs/week8/news_inputs/news_forecast_summary.csv")}
HELD_OUT_MONTHS = 21                           # 2024-01 to 2025-09
PARKS_R_LOWER = {"bookings": 3, "news": 2}     # a2_part2_result.md line 19, news_test_result.md line 20

# From DESIGN of tests/check_detail_star.py
FACT_RESERVATION_ROWS = 7_537_757
FACT_RESERVATION_ROWS_2015_2025 = 7_521_456   # "fact_reservation rows in 2015-01..2025-09" (none after 2025-09)
FACT_NEWS_MATCH_ROWS = 636_731
FACT_NEWS_MATCH_ROWS_2015_2025 = 612_919
FACT_GKG_FILE_ROWS = 403_694
GKG_FILES_OK = 403_565                         # "status ok"
GKG_RECORDS = 735_225_688
GKG_RECORDS_2015_2025 = 703_098_249
DOWNLOADED_BYTES = 2_888_883_328_865
DECOMPRESSED_BYTES = 9_057_213_789_353
# Rows of the 13 star tables, in the order of d02_star_tables.sql: 09 (5 parks, 132 months, 5 x 132 park-months)
# and DESIGN of tests/check_detail_star.py for 10
STAR_ROWS = [("dim_park", 5), ("dim_month", 132), ("fact_park_month", 660), ("fact_park_month_reservations", 660),
             ("fact_month_gkg", 132), ("fact_park_month_news", 660), ("dim_date", 4_748),
             ("dim_time_of_day", 96), ("dim_facility", 90), ("fact_reservation", FACT_RESERVATION_ROWS),
             ("fact_news_match", FACT_NEWS_MATCH_ROWS), ("fact_gkg_file", FACT_GKG_FILE_ROWS),
             ("fact_park_day", 20_090)]
PARKS = sorted(db.PARK_COLOURS)


def read_csv_text(text: str) -> pd.DataFrame:
    return pd.read_csv(io.StringIO(text), dtype=str, keep_default_na=False)


def load_results(path: Path) -> dict:
    """The CSV text of each dataset, from a folder or a zip that holds <dataset>.csv for all ten."""
    names = [d.name for d in db.DATASETS]
    if path.suffix.lower() == ".zip":
        with zipfile.ZipFile(path) as z:
            members = set(z.namelist())
            missing = [n for n in names if f"{n}.csv" not in members]
            if missing:
                raise FileNotFoundError(f"{path.name} has no {', '.join(m + '.csv' for m in missing)}")
            return {n: z.read(f"{n}.csv").decode("utf-8") for n in names}
    missing = [n for n in names if not (path / f"{n}.csv").is_file()]
    if missing:
        raise FileNotFoundError(f"{path} has no {', '.join(m + '.csv' for m in missing)}")
    return {n: (path / f"{n}.csv").read_text(encoding="utf-8") for n in names}


def is_number(text: str) -> bool:
    try:
        float(text)
    except ValueError:
        return False
    return True


def same(a: str, b: str) -> bool:
    """Equal text, or two numbers within REL of each other; an empty field equals only an empty field."""
    if a == b:
        return True
    if a == "" or b == "" or not (is_number(a) and is_number(b)):
        return False
    return math.isclose(float(a), float(b), rel_tol=REL, abs_tol=1e-12)


def sorted_rows(df: pd.DataFrame, keys: list) -> list:
    def key(row):
        return tuple((0, float(row[k]), "") if is_number(row[k]) else (1, 0.0, row[k]) for k in keys)
    return sorted(df.to_dict("records"), key=key)


def as_text(value) -> str:
    return "" if value is None else str(value)


class Report:
    def __init__(self):
        self.lines, self.problems = [], []

    def expect(self, ok: bool, problem: str) -> bool:
        if not ok:
            self.problems.append(problem)
        return ok

    def cells(self, label: str, got: pd.DataFrame, want: pd.DataFrame, keys: list, columns: list) -> bool:
        """Every cell of got equals want, rows matched after sorting both by the keys."""
        if not self.expect(len(got) == len(want), f"{label}: {len(got)} rows, expected {len(want)}"):
            return False
        bad = [(i, c, g[c], w[c]) for i, (g, w) in enumerate(zip(sorted_rows(got, keys), sorted_rows(want, keys)))
               for c in columns if not same(g[c], w[c])]
        for i, c, g, w in bad[:3]:
            self.problems.append(f"{label}: row {i + 1} (sorted by {', '.join(keys)}), {c} = {g!r}, expected {w!r}")
        if len(bad) > 3:
            self.problems.append(f"{label}: {len(bad)} cells differ in all")
        return not bad


def fiscal_window(fpd: pd.DataFrame, first: int, last: int) -> pd.DataFrame:
    """The rows of fact_park_day.csv in fiscal years first..last (October to September), with calendar_date."""
    key = fpd["date_key"].astype(int)
    year, month, day = key // 10000, key // 100 % 100, key % 100
    fiscal = year + (month >= 10).astype(int)
    out = fpd[(fiscal >= first) & (fiscal <= last)].copy()
    out["calendar_date"] = [f"{y:04d}-{m:02d}-{d:02d}" for y, m, d in
                            zip(year[out.index], month[out.index], day[out.index])]
    return out


def column_sum(df: pd.DataFrame, column: str) -> int:
    return int(sum(int(v) for v in df[column] if v != ""))


def round2(text: str) -> Decimal:
    """A number rounded half up to 2 decimals, as ROUND(x, 2) does in Databricks SQL."""
    return Decimal(text).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def forecast_tests_expected(root: Path = ROOT) -> pd.DataFrame:
    """forecast_tests as the primary rows of the two committed summaries imply it, every cell as text."""
    rows = []
    for signal, path in FORECAST_SUMMARIES.items():
        summary = pd.read_csv(root / path, dtype=str, keep_default_na=False)
        for _, s in summary[summary["check"] == "primary"].iterrows():
            lower = {"True": 1, "False": 0}[s["r_lower"]]
            mape_b, mape_r = round2(s["error_b"]), round2(s["error_r"])
            rows.append({"park_code": s["park_code"], "signal": signal, "bar_label": f"{s['park_code']} {signal}",
                         "held_out_months": s["n_months"], "mape_b": str(mape_b), "mape_r": str(mape_r),
                         "mape_reduction": str(mape_b - mape_r),
                         "res_lowered": str(lower if signal == "bookings" else 0),
                         "news_lowered": str(lower if signal == "news" else 0),
                         "months_r_lower": s["months_r_lower"]})
    return pd.DataFrame(rows, columns=db.BY_NAME["forecast_tests"].columns)


def compare(texts: dict, root: Path = ROOT) -> tuple:
    """Compares the ten results (CSV text per dataset name). Returns (lines, problems): one line per dataset that
    matches, and every difference found."""
    r = Report()
    frames = {}
    for d in db.DATASETS:
        df = read_csv_text(texts[d.name])
        frames[d.name] = df
        r.expect(tuple(df.columns) == d.columns, f"{d.name}: columns {list(df.columns)}, expected {list(d.columns)}")
        r.expect(d.rows[0] <= len(df) <= d.rows[1], f"{d.name}: {len(df)} rows, expected {d.rows[0]} to {d.rows[1]}")
    if r.problems:
        return r.lines, r.problems

    fpd = pd.read_csv(root / FACT_PARK_DAY, dtype=str, keep_default_na=False)
    visits = pd.read_csv(root / PARK_MONTH, dtype=str, keep_default_na=False)
    committed = {d.name: pd.read_csv(root / QUERY_RESULTS / f"{d.name}.csv", dtype=str, keep_default_na=False)
                 for d in db.DATASETS if d.path.startswith("databricks/queries/")}

    # heft: one row of totals
    stays_day, news_day = column_sum(fpd, "all_stays"), column_sum(fpd, "news_all")
    want = {"reservations": FACT_RESERVATION_ROWS, "news_matches": FACT_NEWS_MATCH_ROWS,
            "gkg_files": FACT_GKG_FILE_ROWS, "gkg_files_ok": GKG_FILES_OK, "gkg_records": GKG_RECORDS,
            "tb_downloaded": round(DOWNLOADED_BYTES / 1e12, 2), "tb_decompressed": round(DECOMPRESSED_BYTES / 1e12, 2),
            "park_days": len(fpd), "visits": column_sum(visits, "visitors")}
    row = frames["heft"].iloc[0]
    if all([r.expect(same(row[k], as_text(v)), f"heft: {k} = {row[k]!r}, expected {v}") for k, v in want.items()]):
        r.lines.append(f"heft: 9 totals as recorded (reservations {FACT_RESERVATION_ROWS:,}, GKG records "
                       f"{GKG_RECORDS:,}, {want['tb_downloaded']} TB downloaded, visits {want['visits']:,})")

    # star_tables: 13 row counts
    want_tables = pd.DataFrame({"sort_order": [str(i + 1) for i in range(len(STAR_ROWS))],
                                "table_name": [t for t, _ in STAR_ROWS], "row_count": [str(n) for _, n in STAR_ROWS]})
    if r.cells("star_tables", frames["star_tables"], want_tables, ["sort_order"], ["table_name", "row_count"]):
        r.lines.append("star_tables: the 13 row counts as recorded by 09 and 10")

    # grain_ladder: one total at three grains
    r.expect(stays_day == FACT_RESERVATION_ROWS_2015_2025 and news_day == FACT_NEWS_MATCH_ROWS_2015_2025,
             f"{FACT_PARK_DAY.as_posix()}: all_stays {stays_day:,}, news_all {news_day:,}, not the recorded totals")
    want_ladder = pd.DataFrame([
        ["1", FACT_RESERVATION_ROWS, FACT_RESERVATION_ROWS_2015_2025, stays_day, FACT_RESERVATION_ROWS_2015_2025],
        ["2", FACT_NEWS_MATCH_ROWS, FACT_NEWS_MATCH_ROWS_2015_2025, news_day, FACT_NEWS_MATCH_ROWS_2015_2025],
        ["3", GKG_RECORDS, GKG_RECORDS_2015_2025, GKG_RECORDS_2015_2025, GKG_RECORDS_2015_2025]],
        columns=["sort_order", "transaction_all_dates", "transaction_2015_2025", "day_level_2015_2025",
                 "month_level_2015_2025"]).astype(str)
    ladder = frames["grain_ladder"]
    equal_grains = all(same(a, b) and same(b, c) for a, b, c in zip(
        ladder["transaction_2015_2025"], ladder["day_level_2015_2025"], ladder["month_level_2015_2025"]))
    r.expect(equal_grains, "grain_ladder: the transaction, day and month totals of 2015-2025 differ in a row")
    if r.cells("grain_ladder", ladder, want_ladder, ["sort_order"], list(want_ladder.columns)) and equal_grains:
        r.lines.append("grain_ladder: stays, news matches and GKG records equal at the transaction, day and month "
                       "grain")

    # site_nights_daily: every park-day of FY2021-FY2025
    window = fiscal_window(fpd, 2021, 2025)
    if r.cells("site_nights_daily", frames["site_nights_daily"], window, ["park_code", "date_key"],
               ["park_code", "date_key", "calendar_date", "camping_site_nights"]):
        r.lines.append(f"site_nights_daily: {len(window):,} rows, every cell = {FACT_PARK_DAY.as_posix()} "
                       f"FY2021-FY2025 (site-nights {column_sum(window, 'camping_site_nights'):,})")

    # park_month: every park-month
    if r.cells("park_month", frames["park_month"], visits, ["park_code", "month_key"],
               ["park_code", "month_key", "month_start", "visitors"]):
        r.lines.append(f"park_month: {len(visits)} rows, every cell = {PARK_MONTH.as_posix()}")

    # hour_of_day_pt: park totals and busiest hour against q03; labels; the smallest count
    hours = frames["hour_of_day_pt"]
    q03 = committed["q03_release_rush"].set_index("park_code")
    ok = r.expect(sorted(set(hours["park_code"])) == PARKS, f"hour_of_day_pt: parks {sorted(set(hours['park_code']))}")
    for park, h in hours.groupby("park_code"):
        if park not in q03.index:
            continue
        counts = [int(v) for v in h["reservations"]]
        hour_list = [int(v) for v in h["hour_pt"]]
        busiest = h.iloc[counts.index(max(counts))]
        ok &= r.expect(len(set(hour_list)) == len(hour_list) and all(0 <= x <= 23 for x in hour_list),
                       f"hour_of_day_pt: {park} has a repeated hour or one outside 0-23")
        ok &= r.expect(all(lab == f"{x:02d}" for lab, x in zip(h["hour_label"], hour_list)),
                       f"hour_of_day_pt: {park} has an hour_label that is not the two-digit hour")
        ok &= r.expect(sum(counts) == int(q03.at[park, "timed_camping_reservations"]),
                       f"hour_of_day_pt: {park} sums to {sum(counts):,}, q03 timed_camping_reservations "
                       f"{int(q03.at[park, 'timed_camping_reservations']):,}")
        ok &= r.expect(busiest["hour_pt"] == q03.at[park, "busiest_hour_pt"]
                       and same(busiest["pct_of_park"], q03.at[park, "busiest_hour_pct"]),
                       f"hour_of_day_pt: {park} busiest hour {busiest['hour_pt']} ({busiest['pct_of_park']}%), q03 "
                       f"{q03.at[park, 'busiest_hour_pt']} ({q03.at[park, 'busiest_hour_pct']}%)")
        ok &= r.expect(abs(sum(float(v) for v in h["pct_of_park"]) - 100) <= 0.005 * len(h) + 1e-9,
                       f"hour_of_day_pt: {park} shares do not add up to 100")
    smallest = min(int(v) for v in hours["reservations"])
    ok &= r.expect(smallest >= MIN_HOUR_COUNT, f"hour_of_day_pt: the smallest park x hour count is {smallest}, below "
                                               f"{MIN_HOUR_COUNT}: drop park_code from the dataset (privacy)")
    if ok:
        r.lines.append(f"hour_of_day_pt: {len(hours)} park x hour counts; park totals and busiest hour (share "
                       f"included) = q03_release_rush.csv; smallest count {smallest:,} (>= {MIN_HOUR_COUNT})")

    # q02, q03, q07: every cell of the committed results of 11_queries
    for name, want_q in committed.items():
        keys = ["park_code", "days_before_day1"] if name == "q02_otb_lead_times" else ["park_code"]
        if r.expect(list(want_q.columns) == list(db.BY_NAME[name].columns),
                    f"{QUERY_RESULTS.as_posix()}/{name}.csv: columns differ from the dataset"):
            if r.cells(name, frames[name], want_q, keys, list(want_q.columns)):
                r.lines.append(f"{name}: {len(want_q)} rows, every cell = {QUERY_RESULTS.as_posix()}/{name}.csv")

    # forecast_tests: every cell = the primary rows of the two test summaries; the counts the texts state; every bar
    # in the chart's custom order
    tests, want_tests = frames["forecast_tests"], forecast_tests_expected(root)
    ok = r.cells("forecast_tests", tests, want_tests, ["signal", "park_code"], list(want_tests.columns))
    for signal, column in (("bookings", "res_lowered"), ("news", "news_lowered")):
        n = column_sum(tests, column)
        ok &= r.expect(n == PARKS_R_LOWER[signal], f"forecast_tests: {column} sums to {n}, the result documents say "
                                                   f"{PARKS_R_LOWER[signal]}")
    ok &= r.expect(all(v == str(HELD_OUT_MONTHS) for v in tests["held_out_months"]),
                   f"forecast_tests: held_out_months other than {HELD_OUT_MONTHS}")
    ok &= r.expect(sorted(tests["bar_label"]) == sorted(db.HELD_OUT_BARS),
                   f"forecast_tests: bar labels {sorted(tests['bar_label'])}, the chart orders {db.HELD_OUT_BARS}")
    if ok:
        r.lines.append(f"forecast_tests: 10 rows, every cell = the primary rows of "
                       f"{' and '.join(p.name for p in FORECAST_SUMMARIES.values())}; R lower in "
                       f"{PARKS_R_LOWER['bookings']} of 5 parks (bookings) and {PARKS_R_LOWER['news']} of 5 (news)")
    return r.lines, r.problems
