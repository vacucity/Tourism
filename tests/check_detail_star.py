"""Tier 0 check of databricks/notebooks/10_detail_star.py without Spark (DuckDB and pandas). Counts and sums only.

10_detail_star builds seven tables from Silver and from the star of 09: dim_date, dim_time_of_day, dim_facility,
fact_reservation, fact_news_match, fact_gkg_file and fact_park_day. This script recomputes what 10 must find, with
the rules of 05 (silver_reservations, gold_park_month_reservations), 07 (silver_gdelt_matches, silver_gdelt_files,
gold_month_gkg, gold_park_month_news), 02 (silver_holidays, the calendar columns of dim_month) and 10. It never
prints a row: only counts, sums, and the first and last dates of the calendar.

Three modes, run from the repository root:
- expect: every expected number of 10 at full scale. The inputs are the private RIDB pull (the input of 05, in the
  git-ignored data/work/landing/ridb_reservations) and data/landing (GDELT exports, OPM holidays). Then the
  roll-ups atomic -> day -> month are compared with the committed exports of 05 and 07:
  docs/week8/a2_inputs/gold_park_month_reservations.csv, docs/week8/news_inputs/gold_month_gkg.csv and
  gold_park_month_news.csv. Each comparison must give 0 rows on either side. The last line is
  "RESULT: every roll-up equals the committed exports" when they all do.
- sample: a consistent sample for one local run of 09 -> 10 with tests/run_notebook_local.py, written as CSV
  stand-ins to --out-dir, which must lie in data/work/detail_local/ (git-ignored): silver_reservations is row level,
  so any other folder is refused. Written: silver_reservations (1% of the reservations by key, plus every dated
  camping stay without an end date), silver_gdelt_files (5% of the GKG files by a CRC32 of file_ts, plus every
  file that is not ok), silver_gdelt_matches (every match of those files; themes left empty), silver_holidays (all
  rows), and the inputs of 09 recomputed from the same sample with the rules of 05 and 07:
  gold_park_month_reservations, gold_month_gkg and gold_park_month_news. gold_park_month is a stand-in with the real
  660 keys, calendar columns from silver_holidays (02's rules) and synthetic visits, search interest and weather
  (every visitors value is above 5,000,000, so none equals a real one). The CSVs are then read back and the
  expected numbers of 10 for the sample are printed. --fault plants one error for a test run of 10.
- compare-export: compare a fact_park_day.csv written by 10 with the recomputation, at full scale or, with
  --sample-dir, from a sample. Integers must be equal and NULL (an empty field) in the same cells.

Commands, from the repository root (the same pinned versions as the other tests):
  uv run --no-project --python 3.12 --with duckdb==2.0.0 --with pandas==2.2.3 --with numpy==2.1.3 python -I tests/check_detail_star.py expect
  uv run ... python -I tests/check_detail_star.py sample --out-dir data/work/detail_local/sample
  uv run ... python -I tests/check_detail_star.py compare-export --export <folder>/fact_park_day.csv
--data-root names the repository whose data/work holds the pull and the sample (default: this repository).
Exit code 0 when every check passes, 1 otherwise.
"""
import argparse
import calendar
import csv
import gzip
import hashlib
import math
import re
import sys
import time
import zlib
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import duckdb
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]  # repository root
PARKS = ["GRCA", "GRSM", "YELL", "YOSE", "ZION"]  # park_key = rank of park_code (09): GRCA 1 ... ZION 5
PARK_NAMES = {"GRCA": ("Grand Canyon National Park", "AZ"), "GRSM": ("Great Smoky Mountains National Park", "NC, TN"),
              "YELL": ("Yellowstone National Park", "ID, MT, WY"), "YOSE": ("Yosemite National Park", "CA"),
              "ZION": ("Zion National Park", "UT")}
FIRST_YEAR, LAST_YEAR = 2015, 2025  # the 132 months of dim_month
SLOTS_PER_DAY = 96
FILE_NAME = re.compile(r"(matches|daily|audit)_(s[0-9]+)[.]csv([.]gz)?")
COMMITTED = {
    "gold_park_month_reservations": ROOT / "docs" / "week8" / "a2_inputs" / "gold_park_month_reservations.csv",
    "gold_month_gkg": ROOT / "docs" / "week8" / "news_inputs" / "gold_month_gkg.csv",
    "gold_park_month_news": ROOT / "docs" / "week8" / "news_inputs" / "gold_park_month_news.csv",
}
KEYS_CSV = ROOT / "docs" / "week8" / "a2_inputs" / "a2_inputs_park_month.csv"

# The Silver tables of 05, 07 and 02, every column in order: the columns 10 checks (SILVER_COLUMNS in 10), with
# the types of tests/run_notebook_local.py ALL_COLUMNS
SILVER = {
    "silver_reservations": [
        ("reservation_key", "BIGINT"), ("fiscal_year", "INT"), ("park_code", "STRING"), ("facility_id", "STRING"),
        ("facility_name", "STRING"), ("product_id", "STRING"), ("use_type", "STRING"), ("inventory_type", "STRING"),
        ("start_date", "DATE"), ("end_date", "DATE"), ("number_of_people", "INT"), ("total_paid", "DECIMAL(10,2)"),
        ("ordered_at", "TIMESTAMP"), ("ordered_date_utc", "DATE"), ("family", "STRING"), ("updated_at", "TIMESTAMP"),
        ("order_updated_at", "TIMESTAMP"), ("pull_date", "DATE"), ("_source_file", "STRING")],
    "silver_gdelt_matches": [
        ("record_id", "STRING"), ("file_ts", "STRING"), ("file_day", "DATE"), ("month_key", "INT"),
        ("park_code", "STRING"), ("matched_fields", "STRING"), ("source", "STRING"), ("url", "STRING"),
        ("url_path", "STRING"), ("url_rule", "INT"), ("tone", "DOUBLE"), ("themes", "STRING"), ("shard", "STRING"),
        ("pull_date", "DATE")],
    "silver_gdelt_files": [
        ("file_ts", "STRING"), ("file_day", "DATE"), ("month_key", "INT"), ("url", "STRING"),
        ("expected_bytes", "BIGINT"), ("downloaded_bytes", "BIGINT"), ("decompressed_bytes", "BIGINT"),
        ("md5_ok", "INT"), ("rows_read", "BIGINT"), ("malformed_rows", "BIGINT"), ("matched_rows", "BIGINT"),
        ("status", "STRING"), ("error", "STRING"), ("seconds", "DOUBLE"), ("processed_at", "STRING"),
        ("shard", "STRING"), ("pull_date", "DATE")],
    "silver_holidays": [
        ("holiday_date", "DATE"), ("holiday_name", "STRING"), ("year", "INT"), ("month", "INT"), ("month_key", "INT"),
        ("day_of_week", "INT"), ("weekday_name", "STRING"), ("three_day_weekend", "INT"), ("weekday_listed", "STRING"),
        ("schedule_year", "INT")],
}
DUCK_TYPES = {"BIGINT": "BIGINT", "INT": "INTEGER", "STRING": "VARCHAR", "DATE": "DATE", "DOUBLE": "DOUBLE",
              "DECIMAL(10,2)": "DECIMAL(10,2)", "TIMESTAMP": "TIMESTAMPTZ"}

# The program families of 05 (silver_reservations)
FAMILY = """CASE
    WHEN facility_id IN ('274348', '10112471') THEN 'bus_parking'
    WHEN facility_id IN ('233374', '258488', '255304') AND inventory_type NOT LIKE '%LOTTERY%' THEN 'event'
    WHEN inventory_type IN ('Site', 'CAMPING') AND COALESCE(use_type, '') <> 'Day' THEN 'camping'
    WHEN inventory_type IN ('Site', 'CAMPING') THEN 'dayuse_site'
    WHEN inventory_type IN ('PERMIT', 'Entrance', 'ERR') THEN 'permit'
    WHEN inventory_type IN ('LOTTERY', 'LOTTERY_PERMIT', 'LOTTERY_TICKET', 'LOTTERY_CAMPING', 'QUEUE_LOTTERY') THEN 'lottery'
    WHEN inventory_type IN ('TICKET', 'TIMED_ENTRY') THEN 'entry_ticket'
    WHEN inventory_type = 'ACTIVITYPASS' THEN 'activity_pass'
    WHEN inventory_type = 'POS' THEN 'pos'
    ELSE 'other' END"""

# The values the design measured on 2026-12-01 (aggregates of the 2026-11-15 pull and the 2026-11-13 exports).
# expect prints each recomputed value next to them.
DESIGN = {
    "dim_date rows": 4_748, "dim_time_of_day rows": 96, "dim_facility rows": 90,
    "silver_reservations rows": 7_586_234, "undated reservations": 48_477, "fact_reservation rows": 7_537_757,
    "fact_reservation rows in 2015-01..2025-09": 7_521_456, "fact_reservation rows before 2015": 16_301,
    "order_time_key NULL": 708_924, "nights NULL": 3_132_320, "number_of_people NULL": 3_193_717,
    "use_type NULL": 4_198_965, "total_paid = 0": 167_921, "negative lead_days": 36_462,
    "TO_DATE(ordered_at) <> ordered_date_utc": 0, "product_id distinct (all Silver rows)": 6_039,
    "camping nights (all camping rows)": 6_149_047, "camping site-nights 2015-01-01..2025-09-30": 6_120_109,
    "site-night formula that counts open-ended stays to the window end": 6_510_054,
    "fact_news_match rows": 636_731, "fact_news_match rows in 2015-01..2025-12": 612_919,
    "fact_news_match rows in 2026": 23_812, "url_rule = 1": 184_220, "url_rule = 1 in 2015-01..2025-12": 174_604,
    "source NULL": 8, "source distinct": 13_834,
    "fact_gkg_file rows": 403_694, "fact_gkg_file rows in 2015-01..2025-12": 373_743, "fact_gkg_file rows in 2026": 29_951,
    "status ok": 403_565, "status missing_on_server": 128, "status md5_mismatch": 1,
    "records": 735_225_688, "records in 2015-01..2025-12": 703_098_249, "malformed_rows": 7_396,
    "matched_rows": 636_731, "downloaded_bytes": 2_888_883_328_865, "decompressed_bytes": 9_057_213_789_353,
    "scan_seconds (rounded)": 526_935,
    "fact_park_day rows": 20_090, "fact_park_day rows with reservation measures NULL": 460,
    "fact_park_day rows with news NULL": 325, "days of 2015-2025 without an ok GKG file": 65,
    "park-days with a stay start": 15_846, "park-days with a camping site-night": 15_331, "park-days with a match": 19_132,
    "silver_holidays rows": 170, "holidays in 2015-2025": 115, "holidays in 2014": 0,
    "R2 camping_otb": 1_903_377, "R2 camping_stays": 2_958_004, "R2 camping_paid0_stays": 118_103,
    "R2 all_otb": 4_292_972, "R2 all_stays": 7_521_456,
}


def say(text: str = "") -> None:
    print(text, flush=True)


def sql_list(values) -> str:
    """A SQL IN list; NULL when empty (IN (NULL) is never true)."""
    return ", ".join(str(v) for v in values) if values else "NULL"


# ---------------------------------------------------------------------------------------------------------------
# Loading Silver at full scale

def newest_export_files(landing: Path, folder: str, dataset: str) -> list[tuple[Path, str, str]]:
    """(file, shard, pull_date) of each shard of one GDELT export, from the newest pull_date= folder that holds it,
    as 07's Silver keeps them."""
    newest = {}
    for f in sorted((landing / folder).glob("pull_date=*/*")):
        m = FILE_NAME.fullmatch(f.name)
        assert m and m.group(1) == dataset, f"unexpected file {f}"
        shard, pull = m.group(2), f.parent.name
        if shard not in newest or pull > newest[shard][1]:
            newest[shard] = (f, pull)
    assert newest, f"no export files under {landing / folder}"
    return [(f, shard, pull.removeprefix("pull_date=")) for shard, (f, pull) in sorted(newest.items())]


def read_export(path: Path, columns: list[str]):
    """Yield the given columns of every row of one export file, as text (Python's csv module wrote the files)."""
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader)
        index = [header.index(c) for c in columns]
        for row in reader:
            assert len(row) == len(header), f"{path}: a row with {len(row)} fields, expected {len(header)}"
            yield [row[i] for i in index]


def to_float(text: str):
    """TRY_CAST(text AS DOUBLE): None when empty or not a number."""
    try:
        return float(text) if text != "" else None
    except ValueError:
        return None


def to_int(text: str):
    """TRY_CAST(text AS BIGINT): None when empty or not a whole number."""
    return int(text) if re.fullmatch(r"-?[0-9]+", text) else None


def file_day(file_ts: str):
    try:
        return date(int(file_ts[0:4]), int(file_ts[4:6]), int(file_ts[6:8]))
    except ValueError:
        return None


def silver_holidays(landing: Path) -> pd.DataFrame:
    """silver_holidays with the rules of 02_silver: footnote stars removed, curly apostrophes straightened,
    Inauguration Day dropped, a December New Year's Day dated in the year before its table, and each schedule_year
    from the newest pull that holds it."""
    rows = []
    for f in sorted((landing / "federal_holidays").glob("pull_date=*/*.csv")):
        pull = f.parent.name.removeprefix("pull_date=")
        with f.open(encoding="utf-8", newline="") as fh:
            for r in csv.DictReader(fh):
                rows.append((pull, f.name, r))
    newest = {}  # schedule_year -> (pull, file name): DENSE_RANK over pull_date DESC, _source_file DESC
    for pull, name, r in rows:
        year = to_int(r["schedule_year"].strip())
        newest[year] = max(newest.get(year, ("", "")), (pull, name))
    out = []
    for pull, name, r in rows:
        schedule_year = to_int(r["schedule_year"].strip())
        if (pull, name) != newest[schedule_year]:
            continue
        holiday_name = r["holiday_name"].replace("’", "'").strip()
        if holiday_name == "Inauguration Day":
            continue
        date_clean = r["date_text"].replace("*", "").strip()
        weekday_listed = date_clean.split(",")[0]
        month_day = date_clean.split(",")[-1].strip()
        year = schedule_year - 1 if holiday_name.startswith("New Year") and "December" in date_clean else schedule_year
        try:
            d = datetime.strptime(f"{year} {month_day}", "%Y %B %d").date()
        except ValueError:
            continue  # TRY_TO_TIMESTAMP gives NULL, and 02 drops the row
        dow = (d.weekday() + 1) % 7 + 1  # 1 = Sunday ... 7 = Saturday, as DAYOFWEEK
        out.append((d, holiday_name, d.year, d.month, d.year * 100 + d.month, dow, calendar.day_name[d.weekday()],
                    1 if dow in (2, 6) else 0, weekday_listed, schedule_year))
    return pd.DataFrame(out, columns=[c for c, _ in SILVER["silver_holidays"]])


def load_full(con, pull_root: Path, landing: Path, rule) -> None:
    """The four Silver tables at full scale, as views or tables of the DuckDB connection."""
    pulls = sorted(p for p in pull_root.glob("pull_date=*") if p.is_dir())
    assert pulls, f"no pull_date= folder in {pull_root}: the private RIDB pull (input of 05) is needed"
    for p in pulls:
        assert (p / "_manifest.json").is_file(), f"{p}: no _manifest.json"
    files = f"{pull_root.as_posix()}/pull_date=*/*.parquet"
    raw = f"read_parquet('{files}', filename = true)"
    con.execute(f"CREATE VIEW raw_pull AS SELECT * EXCLUDE (filename), filename AS _source_file FROM {raw}")
    rows, keys = con.execute("SELECT COUNT(*), COUNT(DISTINCT reservation_key) FROM raw_pull").fetchone()
    # 05: the newest pull wins for each reservation_key. With one row per key there is nothing to choose.
    newest = "raw_pull" if rows == keys else """(SELECT * FROM raw_pull QUALIFY ROW_NUMBER() OVER (
        PARTITION BY reservation_key ORDER BY pull_date DESC, _source_file DESC) = 1)"""
    say(f"RIDB pull: {len(pulls)} pull_date= folder(s), {rows:,} rows, {keys:,} distinct reservation_key")
    con.execute(f"""
        CREATE VIEW silver_reservations AS
        SELECT reservation_key, fiscal_year, park_code, facility_id,
               trim(translate(facility_name, chr(92) || chr(10) || chr(13), '')) AS facility_name,
               product_id, use_type, inventory_type, start_date, end_date, number_of_people, total_paid,
               ordered_at, ordered_date_utc, {FAMILY} AS family,
               updated_at, order_updated_at, pull_date, _source_file
        FROM {newest} AS r""")

    # GDELT: the newest pull of each shard, typed as in 07 (an empty field is NULL)
    t0 = time.time()
    m_cols = ["record_id", "file_ts", "park_code", "matched_fields", "source", "url", "tone"]
    data = {c: [] for c in m_cols + ["shard", "pull_date"]}
    for path, shard, pull in newest_export_files(landing, "gdelt_matches", "matches"):
        for row in read_export(path, m_cols):
            for c, v in zip(m_cols, row):
                data[c].append(v if v != "" else None)
            data["shard"].append(shard)
            data["pull_date"].append(pull)
    data["tone"] = pd.array([to_float(v) if v is not None else None for v in data["tone"]], dtype="Float64")
    data["url_rule"] = [int(rule.passes(p, u)) if p in rule.PATTERNS and u is not None else None
                        for p, u in zip(data["park_code"], data["url"])]
    matches = pd.DataFrame(data)
    del data
    con.register("matches_df", matches)
    con.execute("""
        CREATE TABLE silver_gdelt_matches AS
        SELECT record_id, file_ts,
               TRY_CAST(substr(file_ts, 1, 4) || '-' || substr(file_ts, 5, 2) || '-' || substr(file_ts, 7, 2) AS DATE) AS file_day,
               TRY_CAST(substr(file_ts, 1, 6) AS INTEGER) AS month_key,
               park_code, matched_fields, source, url, CAST(url_rule AS INTEGER) AS url_rule, tone, shard,
               CAST(pull_date AS DATE) AS pull_date
        FROM matches_df""")
    con.unregister("matches_df")
    del matches

    a_cols = [c for c, _ in SILVER["silver_gdelt_files"] if c not in ("file_day", "month_key", "shard", "pull_date")]
    data = {c: [] for c in a_cols + ["shard", "pull_date"]}
    for path, shard, pull in newest_export_files(landing, "gdelt_audit", "audit"):
        for row in read_export(path, a_cols):
            for c, v in zip(a_cols, row):
                data[c].append(v)
            data["shard"].append(shard)
            data["pull_date"].append(pull)
    audit = pd.DataFrame(data)
    del data
    con.register("audit_df", audit)
    con.execute("""
        CREATE TABLE silver_gdelt_files AS
        SELECT NULLIF(file_ts, '') AS file_ts,
               TRY_CAST(substr(file_ts, 1, 4) || '-' || substr(file_ts, 5, 2) || '-' || substr(file_ts, 7, 2) AS DATE) AS file_day,
               TRY_CAST(substr(file_ts, 1, 6) AS INTEGER) AS month_key,
               NULLIF(url, '') AS url,
               TRY_CAST(expected_bytes AS BIGINT) AS expected_bytes, TRY_CAST(downloaded_bytes AS BIGINT) AS downloaded_bytes,
               TRY_CAST(decompressed_bytes AS BIGINT) AS decompressed_bytes, TRY_CAST(md5_ok AS INTEGER) AS md5_ok,
               TRY_CAST(rows_read AS BIGINT) AS rows_read, TRY_CAST(malformed_rows AS BIGINT) AS malformed_rows,
               TRY_CAST(matched_rows AS BIGINT) AS matched_rows, NULLIF(status, '') AS status, NULLIF(error, '') AS error,
               TRY_CAST(seconds AS DOUBLE) AS seconds, NULLIF(processed_at, '') AS processed_at, shard,
               CAST(pull_date AS DATE) AS pull_date
        FROM audit_df""")
    con.unregister("audit_df")
    del audit
    con.register("holidays_df", silver_holidays(landing))
    con.execute("CREATE TABLE silver_holidays AS SELECT * FROM holidays_df")
    con.unregister("holidays_df")
    say(f"GDELT and holidays loaded in {time.time() - t0:.0f} s")


def load_sample(con, folder: Path) -> None:
    """The four Silver tables from the CSV stand-ins of a sample: every field read as text, an empty field as NULL,
    then cast to the type of SILVER (the rule of tests/run_notebook_local.py)."""
    for table, columns in SILVER.items():
        path = (folder / f"{table}.csv").as_posix()
        casts = ", ".join(f"CAST(NULLIF({c}, '') AS {DUCK_TYPES[t]}) AS {c}" for c, t in columns)
        con.execute(f"""CREATE TABLE {table} AS SELECT {casts}
                        FROM read_csv('{path}', header = true, all_varchar = true, quote = '"', escape = '"')""")


# ---------------------------------------------------------------------------------------------------------------
# The tables of 10 (and the dimensions of 09 that 10 reads), recomputed in DuckDB and Python

def calendar_months() -> pd.DataFrame:
    """dim_month of 09, with the calendar columns of 02 (silver_park_month): 132 months."""
    rows = []
    for y in range(FIRST_YEAR, LAST_YEAR + 1):
        for m in range(1, 13):
            days = calendar.monthrange(y, m)[1]
            weekend = sum(1 for d in range(1, days + 1) if date(y, m, d).weekday() >= 5)
            rows.append((y * 100 + m, date(y, m, 1), days, weekend))
    return pd.DataFrame(rows, columns=["month_key", "month_start", "days_in_month", "weekend_days"])


def build_star(con) -> dict:
    """Creates dim_park, dim_month, dim_date, dim_time_of_day, fact_reservation, fact_news_match, fact_gkg_file and
    fact_park_day in DuckDB, with the rules of 10, and returns the values 10 computes once."""
    con.execute("SET TimeZone = 'UTC'")
    con.register("parks_df", pd.DataFrame({"park_key": range(1, len(PARKS) + 1), "park_code": PARKS}))
    con.execute("CREATE TABLE dim_park AS SELECT CAST(park_key AS INTEGER) AS park_key, park_code FROM parks_df")
    con.register("months_df", calendar_months())
    con.execute("""
        CREATE TABLE dim_month AS
        SELECT m.month_key, CAST(m.month_start AS DATE) AS month_start, m.days_in_month, m.weekend_days,
               COALESCE(h.holiday_count, 0) AS holiday_count, COALESCE(h.three_day_weekend_count, 0) AS three_day_weekend_count
        FROM months_df AS m
        LEFT JOIN (SELECT month_key, COUNT(*) AS holiday_count, SUM(three_day_weekend) AS three_day_weekend_count
                   FROM silver_holidays GROUP BY month_key) AS h USING (month_key)""")

    # The values 10 computes once and inlines
    lo, hi = con.execute("""
        SELECT LEAST(r.lo, f.lo, DATE '2015-01-01'), GREATEST(r.hi, f.hi, DATE '2025-12-01')
        FROM (SELECT LEAST(MIN(start_date), MIN(ordered_date_utc)) AS lo,
                     GREATEST(MAX(start_date), MAX(ordered_date_utc)) AS hi FROM silver_reservations) AS r,
             (SELECT MIN(file_day) AS lo, MAX(file_day) AS hi FROM silver_gdelt_files) AS f""").fetchone()
    first_day, last_day = date(lo.year, 1, 1), date(hi.year, 12, 31)
    timed = [r[0] for r in con.execute("""
        SELECT fiscal_year FROM silver_reservations WHERE start_date IS NOT NULL GROUP BY fiscal_year
        HAVING SUM(CASE WHEN strftime(timezone('UTC', ordered_at), '%H:%M:%S') <> '00:00:00' THEN 1 ELSE 0 END) > 0
        ORDER BY fiscal_year""").fetchall()]
    last_fy = con.execute("SELECT MAX(fiscal_year) FROM silver_reservations").fetchone()[0]
    p = {"first_day": first_day, "last_day": last_day, "timed": timed, "last_fiscal_year": last_fy,
         "last_key": last_fy * 100 + 9, "last_published_day": date(last_fy, 9, 30),
         "window_first": date(FIRST_YEAR, 1, 1), "window_last": date(LAST_YEAR, 12, 31)}

    # dim_date in Python: one row per day, holidays by a dictionary lookup (10 uses a LEFT JOIN)
    holidays = {r[0]: (r[1], r[2]) for r in con.execute(
        "SELECT holiday_date, holiday_name, three_day_weekend FROM silver_holidays").fetchall()}
    covered = {r[0] for r in con.execute("SELECT DISTINCT schedule_year FROM silver_holidays").fetchall()}
    rows, d = [], first_day
    while d <= last_day:
        dow = (d.weekday() + 1) % 7 + 1
        hol = holidays.get(d)
        rows.append((d.year * 10000 + d.month * 100 + d.day, d, d.year, (d.month + 2) // 3, d.month,
                     d.year * 100 + d.month, d.day, dow, calendar.day_abbr[d.weekday()], 1 if dow in (1, 7) else 0,
                     d.year + 1 if d.month >= 10 else d.year,
                     1 if hol else (0 if d.year in covered else None), hol[0] if hol else None,
                     hol[1] if hol else (0 if d.year in covered else None)))
        d += timedelta(days=1)
    dates = pd.DataFrame(rows, columns=[
        "date_key", "calendar_date", "year", "quarter", "month", "month_key", "day_of_month", "day_of_week",
        "day_name", "is_weekend", "fiscal_year", "is_holiday", "holiday_name", "three_day_weekend"])
    for c in ["is_holiday", "three_day_weekend"]:
        dates[c] = pd.array([None if x is None or x != x else int(x) for x in dates[c]], dtype="Int64")
    con.register("dates_df", dates)
    con.execute("""CREATE TABLE dim_date AS SELECT * REPLACE (CAST(calendar_date AS DATE) AS calendar_date,
                   CAST(is_holiday AS INTEGER) AS is_holiday, CAST(three_day_weekend AS INTEGER) AS three_day_weekend)
                   FROM dates_df""")
    con.execute("CREATE TABLE dim_time_of_day AS SELECT t AS time_key, t // 4 AS hour_utc, (t % 4) * 15 AS minute_utc "
                "FROM range(96) AS r(t)")

    con.execute(f"""
        CREATE VIEW fact_reservation AS
        SELECT r.reservation_key, p.park_key, r.park_code, r.facility_id, r.facility_name, r.start_date,
               r.ordered_date_utc,
               CASE WHEN r.fiscal_year IN ({sql_list(timed)})
                    THEN hour(timezone('UTC', r.ordered_at)) * 4 + minute(timezone('UTC', r.ordered_at)) // 15 END AS order_time_key,
               r.fiscal_year, r.family, r.inventory_type, r.use_type, r.product_id,
               CAST(datediff('day', r.start_date, r.end_date) AS INTEGER) AS nights, r.end_date, r.number_of_people,
               r.total_paid, CAST(datediff('day', r.ordered_date_utc, r.start_date) AS INTEGER) AS lead_days, r.ordered_at,
               CASE WHEN r.ordered_date_utc < make_date(year(r.start_date), month(r.start_date), 1) THEN 1 ELSE 0 END AS is_otb
        FROM silver_reservations AS r
        LEFT JOIN dim_park AS p ON p.park_code = r.park_code
        WHERE r.start_date IS NOT NULL""")
    con.execute("""
        CREATE VIEW fact_news_match AS
        SELECT m.record_id, m.url, p.park_key, m.park_code, m.file_ts, m.file_day,
               CAST(substr(m.file_ts, 1, 8) AS INTEGER) AS file_date_key,
               CAST(substr(m.file_ts, 9, 2) AS INTEGER) * 4 + CAST(substr(m.file_ts, 11, 2) AS INTEGER) // 15 AS file_time_key,
               m.source, m.matched_fields, m.url_rule, m.tone
        FROM silver_gdelt_matches AS m LEFT JOIN dim_park AS p ON p.park_code = m.park_code""")
    con.execute("""
        CREATE VIEW fact_gkg_file AS
        SELECT f.file_ts, f.file_day, f.month_key,
               CAST(substr(f.file_ts, 1, 8) AS INTEGER) AS file_date_key,
               CAST(substr(f.file_ts, 9, 2) AS INTEGER) * 4 + CAST(substr(f.file_ts, 11, 2) AS INTEGER) // 15 AS file_time_key,
               f.status, CASE WHEN f.status = 'ok' THEN 1 ELSE 0 END AS is_ok,
               CASE WHEN f.status = 'ok' THEN f.rows_read ELSE 0 END AS records,
               f.malformed_rows, f.matched_rows, f.downloaded_bytes, f.decompressed_bytes, f.seconds AS scan_seconds
        FROM silver_gdelt_files AS f""")

    # fact_park_day: dim_park x the days of dim_month; site-nights by expanding each camping stay into its nights
    con.execute(f"""
        CREATE TABLE fact_park_day AS
        WITH days AS (
          SELECT p.park_key, d.date_key, d.calendar_date FROM dim_park AS p CROSS JOIN dim_date AS d
          WHERE d.month_key IN (SELECT month_key FROM dim_month)),
        stays AS (
          SELECT park_key, start_date AS day,
                 SUM(CASE WHEN family = 'camping' AND is_otb = 1 THEN 1 ELSE 0 END) AS camping_otb,
                 SUM(CASE WHEN family = 'camping' THEN 1 ELSE 0 END) AS camping_stays,
                 SUM(CASE WHEN family = 'camping' AND total_paid = 0 THEN 1 ELSE 0 END) AS camping_paid0_stays,
                 SUM(is_otb) AS all_otb, COUNT(*) AS all_stays
          FROM fact_reservation GROUP BY park_key, start_date),
        nights AS (
          SELECT park_key, CAST(night AS DATE) AS day, COUNT(*) AS camping_site_nights
          FROM (SELECT park_key, unnest(generate_series(CAST(start_date AS TIMESTAMP),
                                                        CAST(start_date + (nights - 1) AS TIMESTAMP), INTERVAL 1 DAY)) AS night
                FROM fact_reservation WHERE family = 'camping' AND nights > 0) AS n
          GROUP BY park_key, CAST(night AS DATE)),
        news AS (
          SELECT park_key, file_day AS day, COUNT(*) AS news_all, SUM(url_rule) AS news_url
          FROM fact_news_match GROUP BY park_key, file_day),
        ok_days AS (SELECT file_day AS day FROM fact_gkg_file GROUP BY file_day HAVING SUM(is_ok) > 0)
        SELECT d.park_key, d.date_key,
               CASE WHEN d.calendar_date <= DATE '{p["last_published_day"]}' THEN COALESCE(s.camping_otb, 0) END AS camping_otb,
               CASE WHEN d.calendar_date <= DATE '{p["last_published_day"]}' THEN COALESCE(s.camping_stays, 0) END AS camping_stays,
               CASE WHEN d.calendar_date <= DATE '{p["last_published_day"]}' THEN COALESCE(s.camping_paid0_stays, 0) END AS camping_paid0_stays,
               CASE WHEN d.calendar_date <= DATE '{p["last_published_day"]}' THEN COALESCE(s.all_otb, 0) END AS all_otb,
               CASE WHEN d.calendar_date <= DATE '{p["last_published_day"]}' THEN COALESCE(s.all_stays, 0) END AS all_stays,
               CASE WHEN d.calendar_date <= DATE '{p["last_published_day"]}' THEN COALESCE(n.camping_site_nights, 0) END AS camping_site_nights,
               CASE WHEN k.day IS NOT NULL THEN COALESCE(w.news_all, 0) END AS news_all,
               CASE WHEN k.day IS NOT NULL THEN COALESCE(w.news_url, 0) END AS news_url
        FROM days AS d
        LEFT JOIN stays AS s ON s.park_key = d.park_key AND s.day = d.calendar_date
        LEFT JOIN nights AS n ON n.park_key = d.park_key AND n.day = d.calendar_date
        LEFT JOIN news AS w ON w.park_key = d.park_key AND w.day = d.calendar_date
        LEFT JOIN ok_days AS k ON k.day = d.calendar_date""")
    return p


PARK_DAY_COLUMNS = ["park_key", "date_key", "camping_otb", "camping_stays", "camping_paid0_stays", "all_otb",
                    "all_stays", "camping_site_nights", "news_all", "news_url"]


# ---------------------------------------------------------------------------------------------------------------
# Expected numbers

def one(con, query: str):
    return con.execute(query).fetchone()


def expected(con, p: dict) -> dict:
    """Every number 10 counts or asserts, recomputed; printed, and returned for the comparison with DESIGN."""
    v = {}
    wf, wl, lp = p["window_first"], p["window_last"], p["last_published_day"]
    say(f"\ndim_date bounds: {p['first_day']} .. {p['last_day']} (whole years around the start, order and GKG file "
        f"dates and dim_month); timed fiscal-year files (order times): {p['timed']}")
    say(f"last fiscal year {p['last_fiscal_year']}: last_key {p['last_key']}, last published day {lp}")
    v["dim_date rows"] = one(con, "SELECT COUNT(*) FROM dim_date")[0]
    assert v["dim_date rows"] == (p["last_day"] - p["first_day"]).days + 1
    v["dim_time_of_day rows"] = one(con, "SELECT COUNT(*) FROM dim_time_of_day")[0]
    no_table = con.execute("SELECT year, COUNT(*) FROM dim_date WHERE is_holiday IS NULL GROUP BY year ORDER BY year").fetchall()
    v["dim_date days with is_holiday NULL"] = sum(n for _, n in no_table)
    say("years of dim_date without an OPM holiday table (is_holiday NULL): "
        + (", ".join(f"{y} ({n} days)" for y, n in no_table) or "none"))

    fac = one(con, """SELECT COUNT(DISTINCT facility_id), COUNT(*) FILTER (WHERE names > 1), COUNT(*) FILTER (WHERE parks > 1)
                      FROM (SELECT facility_id, COUNT(DISTINCT facility_name) AS names, COUNT(DISTINCT park_code) AS parks
                            FROM silver_reservations GROUP BY facility_id)""")
    v["dim_facility rows"] = one(con, "SELECT COUNT(*) FROM (SELECT DISTINCT facility_id, facility_name, park_code "
                                      "FROM silver_reservations)")[0]
    v["facilities with 2+ names or 2+ parks"] = fac[1] + fac[2]
    by_park = con.execute("SELECT park_code, COUNT(DISTINCT facility_id) FROM silver_reservations GROUP BY 1 ORDER BY 1").fetchall()
    say("facilities per park: " + ", ".join(f"{k} {n}" for k, n in by_park))

    r = one(con, f"""SELECT COUNT(*), COUNT(DISTINCT reservation_key), SUM(CASE WHEN start_date IS NULL THEN 1 ELSE 0 END),
                     SUM(CASE WHEN CAST(timezone('UTC', ordered_at) AS DATE) IS DISTINCT FROM ordered_date_utc THEN 1 ELSE 0 END),
                     COUNT(DISTINCT product_id)
                     FROM silver_reservations""")
    (v["silver_reservations rows"], keys, v["undated reservations"], v["TO_DATE(ordered_at) <> ordered_date_utc"],
     v["product_id distinct (all Silver rows)"]) = r
    assert keys == r[0], "silver_reservations: reservation_key is not unique"
    f = one(con, f"""
        SELECT COUNT(*), COUNT(DISTINCT reservation_key),
               SUM(CASE WHEN start_date BETWEEN DATE '{wf}' AND DATE '{lp}' THEN 1 ELSE 0 END),
               SUM(CASE WHEN start_date < DATE '{wf}' THEN 1 ELSE 0 END),
               SUM(CASE WHEN start_date > DATE '{lp}' THEN 1 ELSE 0 END),
               SUM(CASE WHEN order_time_key IS NULL THEN 1 ELSE 0 END),
               SUM(CASE WHEN nights IS NULL THEN 1 ELSE 0 END), SUM(CASE WHEN end_date IS NULL THEN 1 ELSE 0 END),
               SUM(CASE WHEN nights < 0 THEN 1 ELSE 0 END),
               SUM(CASE WHEN number_of_people IS NULL THEN 1 ELSE 0 END), SUM(CASE WHEN use_type IS NULL THEN 1 ELSE 0 END),
               SUM(CASE WHEN total_paid = 0 THEN 1 ELSE 0 END), SUM(CASE WHEN lead_days < 0 THEN 1 ELSE 0 END),
               COUNT(DISTINCT product_id),
               SUM(CASE WHEN park_key IS NULL OR facility_id IS NULL OR start_date IS NULL OR ordered_date_utc IS NULL
                         OR fiscal_year IS NULL OR family IS NULL OR inventory_type IS NULL OR product_id IS NULL
                         OR total_paid IS NULL OR lead_days IS NULL THEN 1 ELSE 0 END),
               SUM(CASE WHEN (order_time_key IS NOT NULL) <> COALESCE(fiscal_year IN ({sql_list(p['timed'])}), FALSE) THEN 1 ELSE 0 END),
               SUM(CASE WHEN NOT COALESCE(fiscal_year IN ({sql_list(p['timed'])}), FALSE)
                         AND strftime(timezone('UTC', ordered_at), '%H:%M:%S') <> '00:00:00' THEN 1 ELSE 0 END),
               SUM(CASE WHEN family = 'camping' THEN nights END)
        FROM fact_reservation""")
    (v["fact_reservation rows"], fkeys, v["fact_reservation rows in 2015-01..2025-09"], v["fact_reservation rows before 2015"],
     after, v["order_time_key NULL"], v["nights NULL"], end_null, v["negative nights"], v["number_of_people NULL"],
     v["use_type NULL"], v["total_paid = 0"], v["negative lead_days"], v["product_id distinct in fact_reservation"],
     v["fact_reservation rows with a NULL in a NOT NULL column"], v["order_time_key NULL not exactly the untimed files"],
     v["untimed-file order times off midnight UTC"], v["camping nights (all camping rows)"]) = f
    assert fkeys == f[0] and v["nights NULL"] == end_null
    v["fact_reservation rows after the last published day"] = after
    v["fact_reservation + undated = silver_reservations"] = int(f[0] + v["undated reservations"] == v["silver_reservations rows"])
    empty = one(con, """SELECT SUM(CASE WHEN park_code = '' THEN 1 ELSE 0 END) + SUM(CASE WHEN facility_id = '' THEN 1 ELSE 0 END)
                        + SUM(CASE WHEN facility_name = '' THEN 1 ELSE 0 END) + SUM(CASE WHEN product_id = '' THEN 1 ELSE 0 END)
                        + SUM(CASE WHEN use_type = '' THEN 1 ELSE 0 END) + SUM(CASE WHEN inventory_type = '' THEN 1 ELSE 0 END)
                        FROM silver_reservations""")[0]
    v["empty strings in the text columns of silver_reservations"] = empty

    # Camping site-nights: R4's formula, counted to the earlier of the last published day and the last day of
    # dim_month (fact_park_day holds no later day), and two variants of it: the same without the nights IS NOT NULL
    # filter (its end test start + nights > first day is NULL for the open-ended stays, so they drop out anyway), and
    # one that keeps the open-ended stays (LEAST skips NULLs, so they count to the window end)
    ln = min(lp, wl)
    v["camping site-nights 2015-01-01..2025-09-30"] = one(con, f"""
        SELECT SUM(datediff('day', GREATEST(start_date, DATE '{wf}'), LEAST(start_date + nights, DATE '{ln}' + 1)))
        FROM fact_reservation WHERE family = 'camping' AND nights IS NOT NULL
          AND start_date + nights > DATE '{wf}' AND start_date <= DATE '{ln}'""")[0]
    v["R4 formula of 10 without the nights IS NOT NULL filter"] = one(con, f"""
        SELECT SUM(datediff('day', GREATEST(start_date, DATE '{wf}'), LEAST(start_date + nights, DATE '{ln}' + 1)))
        FROM fact_reservation WHERE family = 'camping'
          AND start_date + nights > DATE '{wf}' AND start_date <= DATE '{ln}'""")[0]
    v["site-night formula that counts open-ended stays to the window end"] = one(con, f"""
        SELECT SUM(datediff('day', GREATEST(start_date, DATE '{wf}'), LEAST(end_date, DATE '{ln}' + 1)))
        FROM fact_reservation WHERE family = 'camping' AND COALESCE(end_date > DATE '{wf}', TRUE) AND start_date <= DATE '{ln}'""")[0]
    v["open-ended camping stays (nights NULL)"] = one(
        con, "SELECT COUNT(*) FROM fact_reservation WHERE family = 'camping' AND nights IS NULL")[0]

    nm = one(con, f"""
        SELECT COUNT(*), COUNT(DISTINCT (record_id, url, park_key)),
               SUM(CASE WHEN file_day BETWEEN DATE '{wf}' AND DATE '{wl}' THEN 1 ELSE 0 END),
               SUM(CASE WHEN year(file_day) = 2026 THEN 1 ELSE 0 END),
               SUM(url_rule), SUM(CASE WHEN file_day BETWEEN DATE '{wf}' AND DATE '{wl}' THEN url_rule ELSE 0 END),
               SUM(CASE WHEN source IS NULL THEN 1 ELSE 0 END), COUNT(DISTINCT source),
               SUM(CASE WHEN record_id IS NULL OR url IS NULL OR park_key IS NULL OR file_day IS NULL
                         OR matched_fields IS NULL OR url_rule IS NULL OR tone IS NULL THEN 1 ELSE 0 END),
               COUNT(DISTINCT matched_fields), MIN(file_ts), MAX(file_ts)
        FROM fact_news_match""")
    (v["fact_news_match rows"], mkeys, v["fact_news_match rows in 2015-01..2025-12"], v["fact_news_match rows in 2026"],
     v["url_rule = 1"], v["url_rule = 1 in 2015-01..2025-12"], v["source NULL"], v["source distinct"],
     v["fact_news_match rows with a NULL in a NOT NULL column"], v["matched_fields combinations"], first_ts, last_ts) = nm
    assert mkeys == nm[0], "fact_news_match: (record_id, url, park) is not unique"
    gk = one(con, f"""
        SELECT COUNT(*), COUNT(DISTINCT file_ts), SUM(CASE WHEN file_day BETWEEN DATE '{wf}' AND DATE '{wl}' THEN 1 ELSE 0 END),
               SUM(CASE WHEN year(file_day) = 2026 THEN 1 ELSE 0 END),
               SUM(CASE WHEN status = 'ok' THEN 1 ELSE 0 END), SUM(CASE WHEN status = 'missing_on_server' THEN 1 ELSE 0 END),
               SUM(CASE WHEN status = 'md5_mismatch' THEN 1 ELSE 0 END), SUM(records),
               SUM(CASE WHEN file_day BETWEEN DATE '{wf}' AND DATE '{wl}' THEN records ELSE 0 END),
               SUM(malformed_rows), SUM(matched_rows), SUM(downloaded_bytes), SUM(decompressed_bytes),
               ROUND(SUM(scan_seconds)),
               SUM(CASE WHEN substr(file_ts, 11, 4) NOT IN ('0000', '1500', '3000', '4500') THEN 1 ELSE 0 END),
               SUM(CASE WHEN file_day IS NULL OR status IS NULL OR records IS NULL OR malformed_rows IS NULL OR matched_rows IS NULL
                         OR downloaded_bytes IS NULL OR decompressed_bytes IS NULL OR scan_seconds IS NULL THEN 1 ELSE 0 END)
        FROM fact_gkg_file""")
    (v["fact_gkg_file rows"], fts, v["fact_gkg_file rows in 2015-01..2025-12"], v["fact_gkg_file rows in 2026"],
     v["status ok"], v["status missing_on_server"], v["status md5_mismatch"], v["records"], v["records in 2015-01..2025-12"],
     v["malformed_rows"], v["matched_rows"], v["downloaded_bytes"], v["decompressed_bytes"], v["scan_seconds (rounded)"],
     v["file_ts off the quarter hour"], v["fact_gkg_file rows with a NULL in a NOT NULL column"]) = gk
    assert fts == gk[0], "fact_gkg_file: file_ts is not unique"
    v["scan_seconds (rounded)"] = int(v["scan_seconds (rounded)"])
    v["R8 files with matches but no file row"], v["R8 files whose match rows differ from matched_rows"], v["R8 matches in files not ok"] = one(con, """
        SELECT SUM(CASE WHEN g.file_ts IS NULL THEN 1 ELSE 0 END),
               SUM(CASE WHEN g.file_ts IS NOT NULL AND COALESCE(m.n, 0) <> g.matched_rows THEN 1 ELSE 0 END),
               SUM(CASE WHEN m.n > 0 AND g.is_ok = 0 THEN 1 ELSE 0 END)
        FROM (SELECT file_ts, COUNT(*) AS n FROM fact_news_match GROUP BY file_ts) AS m
        FULL OUTER JOIN fact_gkg_file AS g ON g.file_ts = m.file_ts""")
    say(f"GDELT files {first_ts[:8]} .. {last_ts[:8]} (first and last file day with a match)")

    pd_ = one(con, f"""
        SELECT COUNT(*), SUM(CASE WHEN camping_otb IS NULL THEN 1 ELSE 0 END), SUM(CASE WHEN news_all IS NULL THEN 1 ELSE 0 END),
               SUM(CASE WHEN all_stays > 0 THEN 1 ELSE 0 END), SUM(CASE WHEN camping_site_nights > 0 THEN 1 ELSE 0 END),
               SUM(CASE WHEN news_all > 0 THEN 1 ELSE 0 END), SUM(camping_site_nights),
               SUM(CASE WHEN (camping_otb IS NULL) <> (date_key > {lp.year * 10000 + lp.month * 100 + lp.day})
                         OR (camping_stays IS NULL) <> (camping_otb IS NULL) OR (camping_paid0_stays IS NULL) <> (camping_otb IS NULL)
                         OR (all_otb IS NULL) <> (camping_otb IS NULL) OR (all_stays IS NULL) <> (camping_otb IS NULL)
                         OR (camping_site_nights IS NULL) <> (camping_otb IS NULL) OR (news_url IS NULL) <> (news_all IS NULL)
                    THEN 1 ELSE 0 END),
               SUM(CASE WHEN camping_otb > camping_stays OR all_otb > all_stays OR camping_stays > all_stays THEN 1 ELSE 0 END)
        FROM fact_park_day""")
    (v["fact_park_day rows"], v["fact_park_day rows with reservation measures NULL"], v["fact_park_day rows with news NULL"],
     v["park-days with a stay start"], v["park-days with a camping site-night"], v["park-days with a match"],
     explode, v["fact_park_day rows breaking a NULL rule"], v["fact_park_day rows breaking an order rule"]) = pd_
    v["site-nights: expanded = R4 formula"] = int(explode == v["camping site-nights 2015-01-01..2025-09-30"])
    window_days = one(con, "SELECT COUNT(*) FROM dim_date WHERE month_key IN (SELECT month_key FROM dim_month)")[0]
    v["fact_park_day rows = parks x days of dim_month"] = int(pd_[0] == len(PARKS) * window_days)
    v["days of 2015-2025 without an ok GKG file"] = one(con, f"""
        SELECT COUNT(*) FROM dim_date AS d
        WHERE d.calendar_date BETWEEN DATE '{wf}' AND DATE '{wl}'
          AND NOT EXISTS (SELECT 1 FROM fact_gkg_file AS g WHERE g.file_day = d.calendar_date AND g.is_ok = 1)""")[0]
    v["matches on park-days with news NULL"] = one(con, """
        SELECT COUNT(*) FROM fact_news_match AS m JOIN fact_park_day AS p
          ON p.park_key = m.park_key AND p.date_key = m.file_date_key WHERE p.news_all IS NULL""")[0]

    h = one(con, f"""SELECT COUNT(*), COUNT(DISTINCT holiday_date), SUM(CASE WHEN holiday_date BETWEEN DATE '{wf}' AND DATE '{wl}' THEN 1 ELSE 0 END),
                     SUM(CASE WHEN year(holiday_date) = 2014 THEN 1 ELSE 0 END), MIN(holiday_date), MAX(holiday_date),
                     SUM(CASE WHEN weekday_name <> weekday_listed THEN 1 ELSE 0 END) FROM silver_holidays""")
    v["silver_holidays rows"], distinct_h, v["holidays in 2015-2025"], v["holidays in 2014"], h_min, h_max, v["holiday weekday mismatches"] = h
    assert distinct_h == h[0], "silver_holidays: a date is listed twice, so the LEFT JOIN would double a day"
    say(f"silver_holidays: {h_min} .. {h_max}")
    return v


# ---------------------------------------------------------------------------------------------------------------
# Roll-ups (R2, R3, R6, R7, R9, R10) and the Gold tables of 05 and 07

def rollups(con, p: dict) -> dict[str, pd.DataFrame]:
    """The monthly tables that 10's gates rebuild from the atomic facts and from fact_park_day (keys park_code,
    month_key), and the Gold tables that 05 and 07 build from the same Silver."""
    lk = p["last_key"]
    out = {}
    out["R2 fact_reservation -> park x month"] = con.execute(f"""
        WITH r AS (
          SELECT park_code, year(start_date) * 100 + month(start_date) AS month_key,
                 SUM(CASE WHEN family = 'camping' AND is_otb = 1 THEN 1 ELSE 0 END) AS camping_otb,
                 SUM(CASE WHEN family = 'camping' THEN 1 ELSE 0 END) AS camping_stays,
                 SUM(CASE WHEN family = 'camping' AND total_paid = 0 THEN 1 ELSE 0 END) AS camping_paid0_stays,
                 SUM(is_otb) AS all_otb, COUNT(*) AS all_stays
          FROM fact_reservation GROUP BY ALL)
        SELECT k.park_code, m.month_key,
               CASE WHEN m.month_key <= {lk} THEN COALESCE(r.camping_otb, 0) END AS camping_otb,
               CASE WHEN m.month_key <= {lk} THEN COALESCE(r.camping_stays, 0) END AS camping_stays,
               CASE WHEN m.month_key <= {lk} THEN COALESCE(r.camping_paid0_stays, 0) END AS camping_paid0_stays,
               CASE WHEN m.month_key <= {lk} THEN COALESCE(r.all_otb, 0) END AS all_otb,
               CASE WHEN m.month_key <= {lk} THEN COALESCE(r.all_stays, 0) END AS all_stays
        FROM dim_park AS k CROSS JOIN dim_month AS m LEFT JOIN r ON r.park_code = k.park_code AND r.month_key = m.month_key
        ORDER BY 1, 2""").df()
    out["R2 atomic months outside the monthly fact"] = con.execute("""
        SELECT COUNT(*) AS n FROM (SELECT DISTINCT park_code, year(start_date) * 100 + month(start_date) AS month_key
                                  FROM fact_reservation) AS r
        WHERE r.month_key IN (SELECT month_key FROM dim_month) AND r.park_code NOT IN (SELECT park_code FROM dim_park)""").df()
    out["R3 fact_park_day -> park x month (reservations)"] = con.execute("""
        SELECT k.park_code, d.month_key, SUM(f.camping_otb) AS camping_otb, SUM(f.camping_stays) AS camping_stays,
               SUM(f.camping_paid0_stays) AS camping_paid0_stays, SUM(f.all_otb) AS all_otb, SUM(f.all_stays) AS all_stays
        FROM fact_park_day AS f JOIN dim_date AS d USING (date_key) JOIN dim_park AS k USING (park_key)
        GROUP BY ALL ORDER BY 1, 2""").df()
    out["R6 fact_news_match -> park x month"] = con.execute("""
        WITH c AS (SELECT park_code, file_date_key // 100 AS month_key, COUNT(*) AS news_all, SUM(url_rule) AS news_url
                   FROM fact_news_match GROUP BY ALL),
        k AS (SELECT month_key, SUM(is_ok) AS files_ok, SUM(records) AS records FROM fact_gkg_file GROUP BY month_key)
        SELECT p.park_code, m.month_key,
               CASE WHEN COALESCE(k.files_ok, 0) > 0 THEN COALESCE(c.news_all, 0) END AS news_all,
               CASE WHEN COALESCE(k.files_ok, 0) > 0 THEN COALESCE(c.news_url, 0) END AS news_url
        FROM dim_park AS p CROSS JOIN dim_month AS m LEFT JOIN k USING (month_key)
        LEFT JOIN c ON c.park_code = p.park_code AND c.month_key = m.month_key ORDER BY 1, 2""").df()
    out["R7 fact_park_day -> park x month (news)"] = con.execute("""
        SELECT k.park_code, d.month_key, SUM(f.news_all) AS news_all, SUM(f.news_url) AS news_url
        FROM fact_park_day AS f JOIN dim_date AS d USING (date_key) JOIN dim_park AS k USING (park_key)
        GROUP BY ALL ORDER BY 1, 2""").df()
    out["R9 fact_gkg_file -> month"] = con.execute("""
        WITH g AS (SELECT month_key, COUNT(*) AS files_listed, SUM(is_ok) AS files_ok, SUM(records) AS records
                   FROM fact_gkg_file GROUP BY month_key),
        s AS (SELECT month_key, 96 * COUNT(*) AS slots FROM dim_date GROUP BY month_key)
        SELECT m.month_key, COALESCE(g.files_listed, 0) AS files_listed, COALESCE(g.files_ok, 0) AS files_ok, s.slots,
               COALESCE(g.files_ok, 0) / s.slots AS coverage, COALESCE(g.records, 0) AS records
        FROM dim_month AS m JOIN s USING (month_key) LEFT JOIN g USING (month_key) ORDER BY 1""").df()
    out["R10 dim_date -> dim_month"] = con.execute("""
        SELECT month_key, MIN(calendar_date) AS month_start, COUNT(*) AS days_in_month, SUM(is_weekend) AS weekend_days,
               SUM(is_holiday) AS holiday_count, SUM(three_day_weekend) AS three_day_weekend_count
        FROM dim_date WHERE month_key IN (SELECT month_key FROM dim_month) GROUP BY month_key ORDER BY 1""").df()
    out["dim_month (02's calendar columns)"] = con.execute(
        "SELECT month_key, month_start, days_in_month, weekend_days, holiday_count, three_day_weekend_count "
        "FROM dim_month ORDER BY 1").df()

    # The Gold tables of 05 and 07, recomputed from the same Silver (the sample mode writes them as 09's inputs)
    out["gold_park_month_reservations"] = con.execute(f"""
        WITH g1 AS (
          SELECT park_code, facility_id, family, year(start_date) * 100 + month(start_date) AS month_key,
                 COUNT(*) AS stays, SUM(CASE WHEN total_paid = 0 THEN 1 ELSE 0 END) AS paid0_stays,
                 SUM(CASE WHEN ordered_date_utc < make_date(year(start_date), month(start_date), 1) THEN 1 ELSE 0 END) AS otb,
                 MIN(ordered_date_utc) AS first_order_date
          FROM silver_reservations WHERE start_date IS NOT NULL GROUP BY ALL),
        coverage AS (SELECT park_code, (year(MIN(first_order_date)) + 1) * 100 + month(MIN(first_order_date)) AS first_complete_key
                     FROM g1 WHERE family = 'camping' GROUP BY park_code),
        by_park AS (SELECT park_code, month_key,
                           SUM(CASE WHEN family = 'camping' THEN otb ELSE 0 END) AS camping_otb,
                           SUM(CASE WHEN family = 'camping' THEN stays ELSE 0 END) AS camping_stays,
                           SUM(CASE WHEN family = 'camping' THEN paid0_stays ELSE 0 END) AS camping_paid0_stays,
                           SUM(otb) AS all_otb, SUM(stays) AS all_stays
                    FROM g1 GROUP BY ALL)
        SELECT k.park_code, m.month_key, m.month_start,
               CASE WHEN m.month_key BETWEEN c.first_complete_key AND {lk} THEN 1 ELSE 0 END AS otb_complete,
               CASE WHEN m.month_key <= {lk} THEN COALESCE(b.camping_otb, 0) END AS camping_otb,
               CASE WHEN m.month_key <= {lk} THEN COALESCE(b.camping_stays, 0) END AS camping_stays,
               CASE WHEN m.month_key <= {lk} THEN COALESCE(b.camping_paid0_stays, 0) END AS camping_paid0_stays,
               CASE WHEN m.month_key <= {lk} THEN COALESCE(b.all_otb, 0) END AS all_otb,
               CASE WHEN m.month_key <= {lk} THEN COALESCE(b.all_stays, 0) END AS all_stays
        FROM dim_park AS k CROSS JOIN dim_month AS m
        LEFT JOIN coverage AS c ON c.park_code = k.park_code
        LEFT JOIN by_park AS b ON b.park_code = k.park_code AND b.month_key = m.month_key
        ORDER BY 1, 2""").df()
    out["gold_month_gkg"] = con.execute("""
        WITH a AS (SELECT month_key, COUNT(*) AS files_listed, SUM(CASE WHEN status = 'ok' THEN 1 ELSE 0 END) AS files_ok,
                          SUM(CASE WHEN status = 'ok' THEN rows_read ELSE 0 END) AS records
                   FROM silver_gdelt_files GROUP BY month_key)
        SELECT m.month_key, m.month_start, COALESCE(a.files_listed, 0) AS files_listed, COALESCE(a.files_ok, 0) AS files_ok,
               96 * m.days_in_month AS slots, COALESCE(a.files_ok, 0) / (96 * m.days_in_month) AS coverage,
               COALESCE(a.records, 0) AS records
        FROM dim_month AS m LEFT JOIN a USING (month_key) ORDER BY 1""").df()
    gkg = out["gold_month_gkg"]
    news = con.execute("""
        SELECT k.park_code, m.month_key, m.month_start, c.news_all, c.news_url
        FROM dim_park AS k CROSS JOIN dim_month AS m
        LEFT JOIN (SELECT park_code, month_key, COUNT(*) AS news_all, SUM(url_rule) AS news_url
                   FROM silver_gdelt_matches GROUP BY ALL) AS c ON c.park_code = k.park_code AND c.month_key = m.month_key
        ORDER BY 1, 2""").df()
    news = news.merge(gkg[["month_key", "files_ok", "records"]], on="month_key", how="left")
    has_files = news["files_ok"] > 0
    for c in ["news_all", "news_url"]:
        news[c] = news[c].fillna(0).astype("Int64").where(has_files, pd.NA)
    for c in ["news_all", "news_url"]:  # 07: TRY_DIVIDE(1e6 * count, records), NULL without an ok file
        news[f"{c}_per_million"] = [(1e6 * int(n)) / int(r) if ok and r else None
                                    for n, r, ok in zip(news[c].fillna(0), news["records"], has_files)]
    out["gold_park_month_news"] = news.drop(columns=["files_ok", "records"])
    return out


def compare_frames(name: str, mine: pd.DataFrame, theirs: pd.DataFrame, key: list[str], columns: list[str]) -> int:
    """Rows on one side only, as EXCEPT ALL both ways would count them (keys are unique): keys on one side, plus
    rows whose values differ in any column (NULL equals NULL; doubles compared exactly). Prints and returns the sum."""
    a = mine[key + columns].copy()
    b = theirs[key + columns].copy()
    for df in (a, b):
        df["month_key"] = df["month_key"].astype(int)
        assert not df.duplicated(key).any(), f"{name}: a key repeats"
    m = a.merge(b, on=key, how="outer", suffixes=("_a", "_b"), indicator=True)
    only_a, only_b = int((m["_merge"] == "left_only").sum()), int((m["_merge"] == "right_only").sum())
    both = m[m["_merge"] == "both"]
    differ = pd.Series(False, index=both.index)
    worst = 0.0
    named = []
    for c in columns:
        x, y = both[f"{c}_a"], both[f"{c}_b"]
        xn, yn = x.isna(), y.isna()
        xf = pd.to_numeric(x.where(~xn), errors="coerce").astype("float64")
        yf = pd.to_numeric(y.where(~yn), errors="coerce").astype("float64")
        d = (xn != yn) | (~xn & ~yn & (xf != yf))
        if d.any():
            named.append(c)
        both_vals = ~xn & ~yn
        if both_vals.any():
            worst = max(worst, float((xf[both_vals] - yf[both_vals]).abs().max()))
        differ |= d
    n = int(differ.sum())
    say(f"  {name}: {len(a)} rows; EXCEPT ALL both ways: {only_a + n} / {only_b + n} rows"
        + (f"; columns that differ: {named}" if named else "") + f"; largest absolute difference {worst:.3g}")
    return only_a + only_b + 2 * n


def read_committed(path: Path) -> pd.DataFrame:
    """A committed export as typed columns: an empty field is NULL; numbers parsed, text kept."""
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    for c in df.columns:
        if c in ("park_code", "month_start"):
            continue
        df[c] = [None if t == "" else (int(t) if re.fullmatch(r"-?[0-9]+", t) else float(t)) for t in df[c]]
    return df


def run_rollups(con, p: dict, against: dict[str, pd.DataFrame]) -> int:
    """R2, R3, R6, R7, R9, R10 and the Gold tables of 05 and 07, compared with the monthly tables of `against`
    (the committed exports at full scale; the recomputed Gold of the sample in sample mode)."""
    r = rollups(con, p)
    res, gkg, news = (against["gold_park_month_reservations"], against["gold_month_gkg"],
                      against["gold_park_month_news"])
    counts = ["camping_otb", "camping_stays", "camping_paid0_stays", "all_otb", "all_stays"]
    bad = 0
    say("\nRoll-ups (keys park_code / month_key):")
    bad += compare_frames("R2 fact_reservation -> fact_park_month_reservations", r["R2 fact_reservation -> park x month"],
                          res, ["park_code", "month_key"], counts)
    outside = int(r["R2 atomic months outside the monthly fact"]["n"][0])
    say(f"  R2 atomic park-months of dim_month without a monthly row: {outside}")
    bad += outside
    bad += compare_frames("R3 fact_park_day -> fact_park_month_reservations", r["R3 fact_park_day -> park x month (reservations)"],
                          res, ["park_code", "month_key"], counts)
    r6 = r["R6 fact_news_match -> park x month"].merge(gkg[["month_key", "files_ok", "records"]], on="month_key", how="left")
    for c in ["news_all", "news_url"]:
        r6[f"{c}_per_million"] = [(1e6 * int(n)) / int(rec) if ok > 0 and pd.notna(n) and rec else None
                                  for n, rec, ok in zip(r6[c], r6["records"], r6["files_ok"])]
    bad += compare_frames("R6 fact_news_match -> fact_park_month_news", r6, news, ["park_code", "month_key"],
                          ["news_all", "news_url", "news_all_per_million", "news_url_per_million"])
    bad += compare_frames("R7 fact_park_day -> fact_park_month_news", r["R7 fact_park_day -> park x month (news)"], news,
                          ["park_code", "month_key"], ["news_all", "news_url"])
    bad += compare_frames("R9 fact_gkg_file -> fact_month_gkg", r["R9 fact_gkg_file -> month"], gkg, ["month_key"],
                          ["files_listed", "files_ok", "slots", "coverage", "records"])
    r10, dm = r["R10 dim_date -> dim_month"].copy(), r["dim_month (02's calendar columns)"].copy()
    for df in (r10, dm):
        df["month_start"] = pd.to_datetime(df["month_start"]).dt.strftime("%Y%m%d").astype(int)
    bad += compare_frames("R10 dim_date -> dim_month (02's rules)", r10, dm, ["month_key"],
                          ["month_start", "days_in_month", "weekend_days", "holiday_count", "three_day_weekend_count"])
    hol = one(con, "SELECT SUM(is_holiday) FROM dim_date WHERE month_key IN (SELECT month_key FROM dim_month)")[0]
    listed = one(con, "SELECT COUNT(*) FROM silver_holidays WHERE month_key IN (SELECT month_key FROM dim_month)")[0]
    say(f"  R10 holidays in the months of dim_month: dim_date {hol}, silver_holidays {listed}")
    bad += int(hol != listed)
    say("Gold of 05 and 07 recomputed from the same Silver:")
    bad += compare_frames("gold_park_month_reservations (05's rules)", r["gold_park_month_reservations"], res,
                          ["park_code", "month_key"], ["otb_complete"] + counts)
    bad += compare_frames("gold_month_gkg (07's rules)", r["gold_month_gkg"], gkg, ["month_key"],
                          ["files_listed", "files_ok", "slots", "coverage", "records"])
    bad += compare_frames("gold_park_month_news (07's rules)", r["gold_park_month_news"], news, ["park_code", "month_key"],
                          ["news_all", "news_url", "news_all_per_million", "news_url_per_million"])
    tot = r["R2 fact_reservation -> park x month"][counts].sum()
    say("R2 totals over the 660 park-months: " + ", ".join(f"{c} {int(tot[c]):,}" for c in counts))
    return bad, {f"R2 {c}": int(tot[c]) for c in counts}


# ---------------------------------------------------------------------------------------------------------------
# Modes

def connect(work: Path):
    con = duckdb.connect()
    con.execute("SET threads = 2")
    con.execute("SET memory_limit = '700MB'")
    con.execute(f"SET temp_directory = '{(work / 'duckdb_tmp').as_posix()}'")
    con.execute("SET TimeZone = 'UTC'")
    return con


def load_rule(src: Path):
    sys.path.insert(0, str(src))
    import gdelt_url_rule  # noqa: E402
    say(f"gdelt_url_rule.py sha256 {hashlib.sha256((src / 'gdelt_url_rule.py').read_bytes()).hexdigest()}")
    return gdelt_url_rule


def mode_expect(args) -> int:
    t0 = time.time()
    con = connect(Path(args.data_root) / "data" / "work" / "detail_local")
    load_full(con, Path(args.pull), Path(args.landing), load_rule(Path(args.src)))
    p = build_star(con)
    v = expected(con, p)
    committed = {name: read_committed(path) for name, path in COMMITTED.items()}
    bad, r2 = run_rollups(con, p, committed)
    v.update(r2)
    say(f"\n{'value':<62} {'recomputed':>20} {'design':>20}")
    differ = []
    for name in list(DESIGN) + [n for n in v if n not in DESIGN]:
        got = v.get(name)
        want = DESIGN.get(name, "")
        mark = "" if name not in DESIGN else ("" if got == want else "  <- differs")
        if mark:
            differ.append(name)
        g = f"{got:,}" if isinstance(got, int) else str(got)
        w = f"{want:,}" if isinstance(want, int) else str(want)
        say(f"{name:<62} {g:>20} {w:>20}{mark}")
    zero_rules = [n for n in ["facilities with 2+ names or 2+ parks", "fact_reservation rows with a NULL in a NOT NULL column",
                              "order_time_key NULL not exactly the untimed files", "untimed-file order times off midnight UTC",
                              "negative nights", "fact_news_match rows with a NULL in a NOT NULL column",
                              "fact_gkg_file rows with a NULL in a NOT NULL column", "file_ts off the quarter hour",
                              "R8 files with matches but no file row", "R8 files whose match rows differ from matched_rows",
                              "R8 matches in files not ok", "fact_park_day rows breaking a NULL rule",
                              "fact_park_day rows breaking an order rule", "matches on park-days with news NULL",
                              "holiday weekday mismatches"] if v[n] != 0]
    one_rules = [n for n in ["fact_reservation + undated = silver_reservations", "site-nights: expanded = R4 formula",
                             "fact_park_day rows = parks x days of dim_month"] if v[n] != 1]
    say(f"\nvalues that differ from the design: {differ if differ else 'none'}")
    say(f"rules that must give 0 and do not: {zero_rules if zero_rules else 'none'}; "
        f"equalities that do not hold: {one_rules if one_rules else 'none'}")
    say(f"seconds: {time.time() - t0:.0f}")
    ok = bad == 0 and not zero_rules and not one_rules
    say("RESULT: every roll-up equals the committed exports" if ok else
        f"RESULT: {bad} roll-up rows differ, {len(zero_rules) + len(one_rules)} rules fail")
    return 0 if ok else 1


def inside(path: Path, folder: Path) -> bool:
    return path.resolve().is_relative_to(folder.resolve())


def write_csv(path: Path, columns: list[str], rows) -> int:
    """One header row, NULL as an empty field, floats as repr (they parse back to the same double), dates as
    YYYY-MM-DD, '\\n' line ends."""
    n = 0
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(columns)
        for row in rows:
            w.writerow(["" if v is None or (isinstance(v, float) and math.isnan(v)) else
                        (repr(float(v)) if isinstance(v, float) else (v.isoformat() if isinstance(v, (date, datetime)) else v))
                        for v in row])
            n += 1
    return n


def frame_rows(df: pd.DataFrame):
    """The rows of a frame as Python values: NULL as None, whole numbers as int, doubles as float."""
    for row in df.itertuples(index=False, name=None):
        yield [None if (v is pd.NA or v is None or (isinstance(v, float) and math.isnan(v))) else
               (int(v) if hasattr(v, "dtype") and "int" in str(v.dtype) else
                (float(v) if isinstance(v, float) else v)) for v in row]


def gold_park_month_stand_in(dim_month: pd.DataFrame) -> tuple[list[str], list]:
    """gold_park_month with the real 660 keys (from docs/week8/a2_inputs/a2_inputs_park_month.csv, read with usecols,
    so no visitors value is loaded), 02's calendar columns, and synthetic visits, search interest and weather."""
    keys = pd.read_csv(KEYS_CSV, usecols=["park_code", "month_key", "month_start"], dtype=str)
    got = sorted(keys.itertuples(index=False, name=None))
    grid = sorted((park, str(int(k)), str(s)) for park in PARKS
                  for k, s in zip(dim_month["month_key"], pd.to_datetime(dim_month["month_start"]).dt.strftime("%Y-%m-%d")))
    assert got == grid, f"{KEYS_CSV}: the keys are not the 5 parks x 132 months"
    cal = {int(r.month_key): r for r in dim_month.itertuples(index=False)}
    columns = ["park_code", "park_name", "states", "year", "month", "month_key", "month_seq", "month_start", "visitors",
               "visitors_last_year", "yoy_change_pct", "visitors_12m", "share_of_year", "search_index", "tavg_f", "tmax_f",
               "tmin_f", "prcp_in", "snow_in", "used_backup_station", "holiday_count", "three_day_weekend_count",
               "weekend_days", "days_in_month"]
    rows = []
    for i, park in enumerate(PARKS):
        visits = {}
        for k in sorted(cal):
            y, m = divmod(k, 100)
            visits[k] = 5_000_000 + 1_000 * (i + 1) + 37 * (y * 12 + m) + 97 * ((m * 7 + i) % 12)  # synthetic, > 5M
        year_total = {y: sum(n for k, n in visits.items() if k // 100 == y) for y in range(FIRST_YEAR, LAST_YEAR + 1)}
        for k in sorted(cal):
            y, m = divmod(k, 100)
            c = cal[k]
            last = visits.get((y - 1) * 100 + m)
            window = [visits.get(((y * 12 + m - 1 - j) // 12) * 100 + (y * 12 + m - 1 - j) % 12 + 1) for j in range(12)]
            rows.append([park, PARK_NAMES[park][0], PARK_NAMES[park][1], y, m, k, y * 12 + m - 1, date(y, m, 1),
                         visits[k], last, (100.0 * (visits[k] - last) / last) if last else None,
                         sum(window) if all(w is not None for w in window) else None, visits[k] / year_total[y],
                         (y * 12 + m + 13 * i) % 101, 40.0 + (m * 3 + i) % 30 + 0.25, 55.0 + (m * 3 + i) % 30 + 0.5,
                         25.0 + (m * 3 + i) % 30 + 0.75, round(0.1 * ((m + i) % 40), 2),
                         None if (m + i) % 7 == 0 else round(0.5 * ((m * 5 + i) % 13), 2), (y + m + i) % 2,
                         int(c.holiday_count), int(c.three_day_weekend_count), int(c.weekend_days), int(c.days_in_month)])
    return columns, rows


def select_sample(con, fault: str | None, rule) -> dict[str, tuple[list[str], list]]:
    """The sample rows of the four Silver tables (from the full tables of `con`), with one planted fault or none."""
    say("selecting the sample: reservations with reservation_key % 100 = 7, plus every dated camping stay without an "
        "end date; GKG files with CRC32(file_ts) % 20 = 0, plus every file that is not ok; every match of those files")
    out = {}
    cols = [c for c, _ in SILVER["silver_reservations"]]
    text = []
    for c, t in SILVER["silver_reservations"]:
        if t == "TIMESTAMP":
            text.append(f"strftime(timezone('UTC', {c}), '%Y-%m-%dT%H:%M:%S.%f') || '+00:00' AS {c}")
        elif t in ("DATE", "DECIMAL(10,2)"):
            text.append(f"CAST({c} AS VARCHAR) AS {c}")
        else:
            text.append(c)
    res = con.execute(f"""
        SELECT {', '.join(text)} FROM silver_reservations
        WHERE reservation_key % 100 = 7 OR (family = 'camping' AND start_date IS NOT NULL AND end_date IS NULL)
        ORDER BY reservation_key""").fetchall()
    res = [list(r) for r in res]
    i_src = cols.index("_source_file")
    for r in res:  # the file name only: the full path of the private pull is a local detail
        r[i_src] = Path(r[i_src]).name
    files = con.execute(f"SELECT {', '.join(c for c, _ in SILVER['silver_gdelt_files'])} FROM silver_gdelt_files "
                        "ORDER BY file_ts").fetchall()
    keep = {f[0] for f in files if zlib.crc32(f[0].encode()) % 20 == 0 or f[11] != "ok"}
    files = [list(f) for f in files if f[0] in keep]
    m_cols = ["record_id", "file_ts", "file_day", "month_key", "park_code", "matched_fields", "source", "url",
              "url_rule", "tone", "shard", "pull_date"]
    con.register("keep_df", pd.DataFrame({"file_ts": sorted(keep)}))
    matches = con.execute(f"SELECT {', '.join(m_cols)} FROM silver_gdelt_matches WHERE file_ts IN (SELECT file_ts FROM keep_df) "
                          "ORDER BY file_ts, record_id, url, park_code").fetchall()

    if fault == "facility_two_parks":
        # One reservation of a 2014 stay moves to the next park; its facility keeps its other rows in its own park.
        # 2014 lies outside dim_month, so the monthly inputs of 09 are unchanged.
        i_fac, i_park, i_start = cols.index("facility_id"), cols.index("park_code"), cols.index("start_date")
        n_by_facility = {}
        for r in res:
            n_by_facility[r[i_fac]] = n_by_facility.get(r[i_fac], 0) + 1
        victim = next(r for r in res if r[i_start] and r[i_start] < "2015-01-01" and n_by_facility[r[i_fac]] > 1)
        victim[i_park] = PARKS[(PARKS.index(victim[i_park]) + 1) % len(PARKS)]
        say("FAULT facility_two_parks: one sample reservation (stay start in 2014) moved to another park, so its "
            "facility has rows in two parks")
    if fault == "match_without_file":
        # One real match of a 2026 GKG file that is not in the sample (not in silver_gdelt_files) is added.
        # 2026 lies outside dim_month, so the monthly inputs of 09 are unchanged.
        extra = con.execute(f"""SELECT {', '.join(m_cols)} FROM silver_gdelt_matches
                                WHERE file_ts LIKE '2026%' AND file_ts NOT IN (SELECT file_ts FROM keep_df)
                                ORDER BY file_ts, record_id, url, park_code LIMIT 1""").fetchall()
        matches = list(matches) + extra
        say("FAULT match_without_file: one match of a 2026 GKG file added, the file itself not in silver_gdelt_files")
    con.unregister("keep_df")

    out["silver_reservations"] = (cols, res)
    out["silver_gdelt_files"] = ([c for c, _ in SILVER["silver_gdelt_files"]], files)
    rows = []
    for record_id, file_ts, fday, month_key, park, fields, source, url, url_rule, tone, shard, pull in matches:
        rows.append([record_id, file_ts, fday, month_key, park, fields, source, url, rule.url_path(url), url_rule,
                     tone, None, shard, pull])  # themes: not used by 10, left empty (NULL)
    out["silver_gdelt_matches"] = ([c for c, _ in SILVER["silver_gdelt_matches"]], rows)
    hol = con.execute("SELECT * FROM silver_holidays ORDER BY holiday_date").fetchall()
    out["silver_holidays"] = ([c for c, _ in SILVER["silver_holidays"]], hol)
    return out


def mode_sample(args) -> int:
    t0 = time.time()
    data_root = Path(args.data_root)
    allowed = data_root / "data" / "work" / "detail_local"
    out = Path(args.out_dir)
    if not inside(out, allowed):
        say(f"REFUSED: --out-dir {out} is not inside {allowed}: silver_reservations is row level and may only be "
            "written to the git-ignored data/work. Nothing was written.")
        return 1
    out.mkdir(parents=True, exist_ok=True)
    rule = load_rule(Path(args.src))
    con = connect(allowed)
    load_full(con, Path(args.pull), Path(args.landing), rule)
    tables = select_sample(con, args.fault, rule)
    con.close()
    for table, (columns, rows) in tables.items():
        n = write_csv(out / f"{table}.csv", columns, rows)
        say(f"{table}.csv: {n:,} rows")
    del tables

    # Read the stand-ins back, as the local run will, and recompute the inputs of 09 from them
    con = connect(allowed)
    load_sample(con, out)
    p = build_star(con)
    r = rollups(con, p)
    gold = {"gold_park_month_reservations": r["gold_park_month_reservations"], "gold_month_gkg": r["gold_month_gkg"],
            "gold_park_month_news": r["gold_park_month_news"]}
    for name, df in gold.items():
        df = df.copy()
        df["month_start"] = pd.to_datetime(df["month_start"]).dt.strftime("%Y-%m-%d")
        for c in df.columns:
            if c not in ("park_code", "month_start", "coverage") and not c.endswith("_per_million"):
                df[c] = pd.array([None if pd.isna(x) else int(x) for x in df[c]], dtype="Int64")
        n = write_csv(out / f"{name}.csv", list(df.columns), frame_rows(df))
        say(f"{name}.csv: {n} rows (recomputed from the sample)")
    dm = con.execute("SELECT * FROM dim_month ORDER BY month_key").df()
    columns, rows = gold_park_month_stand_in(dm)
    say(f"gold_park_month.csv: {write_csv(out / 'gold_park_month.csv', columns, rows)} rows (real keys, 02's calendar "
        "columns, synthetic visits, search interest and weather)")
    say("\nExpected numbers of 10 on this sample (compare with the printed counts of the local run):")
    v = expected(con, p)
    for name, value in v.items():
        say(f"  {name:<62} {value:>14,}" if isinstance(value, int) else f"  {name:<62} {value}")
    bad, _ = run_rollups(con, p, {name: read_committed(out / f"{name}.csv") for name in gold})
    say(f"seconds: {time.time() - t0:.0f}")
    say("RESULT: sample written; its roll-ups equal its recomputed 09 inputs" if bad == 0 else
        f"RESULT: sample written, but {bad} roll-up rows differ from its own 09 inputs")
    return 0 if bad == 0 else 1


def mode_compare_export(args) -> int:
    t0 = time.time()
    data_root = Path(args.data_root)
    con = connect(data_root / "data" / "work" / "detail_local")
    if args.sample_dir:
        load_sample(con, Path(args.sample_dir))
    else:
        load_full(con, Path(args.pull), Path(args.landing), load_rule(Path(args.src)))
    build_star(con)
    want = con.execute(f"SELECT p.park_code, f.* FROM fact_park_day AS f JOIN dim_park AS p USING (park_key) "
                       f"ORDER BY f.park_key, f.date_key").df()
    got = pd.read_csv(args.export, dtype=str, keep_default_na=False)
    expected_columns = ["park_key", "park_code", "date_key"] + PARK_DAY_COLUMNS[2:]
    if list(got.columns) != expected_columns:
        say(f"RESULT: columns {list(got.columns)}, expected {expected_columns}")
        return 1
    problems = 0
    if len(got) != len(want):
        say(f"rows: file {len(got)}, recomputed {len(want)}")
        problems += 1
    got_keys = list(zip(got["park_key"], got["date_key"]))
    want_keys = [(str(int(a)), str(int(b))) for a, b in zip(want["park_key"], want["date_key"])]
    if sorted(got_keys) != sorted(want_keys) or len(set(got_keys)) != len(got_keys):
        say("the keys (park_key, date_key) differ from the recomputation or repeat")
        problems += 1
    else:
        g = got.set_index(["park_key", "date_key"]).loc[want_keys]
        if list(g["park_code"]) != list(want["park_code"]):
            say("park_code differs from the recomputation (park_key = rank of park_code)")
            problems += 1
        for c in PARK_DAY_COLUMNS[2:]:
            n = 0
            for text, value in zip(g[c], want[c]):
                if text == "" and pd.isna(value):
                    continue
                if text == "" or pd.isna(value) or not re.fullmatch(r"-?[0-9]+", text) or int(text) != int(value):
                    n += 1
            file_sum = int(pd.to_numeric(g[c].where(g[c] != ""), errors="coerce").sum())
            say(f"  {c}: {n} rows differ; NULL rows {int((g[c] == '').sum())} (file) / {int(want[c].isna().sum())} "
                f"(recomputed); sum {file_sum:,} / {int(want[c].sum()):,}")
            problems += n
    say(f"seconds: {time.time() - t0:.0f}")
    say("RESULT: fact_park_day.csv matches the recomputation" if problems == 0 else f"RESULT: {problems} differences")
    return 0 if problems == 0 else 1


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("mode", choices=["expect", "sample", "compare-export"])
    ap.add_argument("--data-root", default=str(ROOT),
                    help="the repository whose git-ignored data/work holds the private pull and the sample (default: this one)")
    ap.add_argument("--pull", help="the RIDB pull folder (default: <data-root>/data/work/landing/ridb_reservations)")
    ap.add_argument("--landing", default=str(ROOT / "data" / "landing"))
    ap.add_argument("--src", default=str(ROOT / "src"), help="the folder with gdelt_url_rule.py")
    ap.add_argument("--out-dir", help="sample: the folder for the stand-ins, inside <data-root>/data/work/detail_local")
    ap.add_argument("--fault", choices=["facility_two_parks", "match_without_file"],
                    help="sample: plant one error, for a test run of 10 that must stop at a gate")
    ap.add_argument("--export", help="compare-export: the fact_park_day.csv written by 10")
    ap.add_argument("--sample-dir", help="compare-export: recompute from this sample instead of the full data")
    args = ap.parse_args()
    args.pull = args.pull or str(Path(args.data_root) / "data" / "work" / "landing" / "ridb_reservations")
    csv.field_size_limit(2**31 - 1)  # a themes field may be longer than the default limit of 131,072 characters
    if args.mode == "expect":
        return mode_expect(args)
    if args.mode == "sample":
        assert args.out_dir, "sample needs --out-dir"
        return mode_sample(args)
    assert args.export, "compare-export needs --export"
    return mode_compare_export(args)


if __name__ == "__main__":
    sys.exit(main())
