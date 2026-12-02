"""Run a Databricks notebook (.py or .sql source format) cell by cell on local PySpark, for tests and CI.

Written for databricks/notebooks/01_bronze.py, 02_silver.sql, 03_gold.sql, 07_gdelt_news.py, 08_news_test.py,
09_star_schema.py, 10_detail_star.py and 11_queries.py. The notebook's own code runs; only what local Spark cannot
do is replaced:
- %md cells are skipped. %sql cells, and every cell of a .sql notebook that is not markdown, are split into
  statements and run with spark.sql(); a SELECT or WITH query among them is also executed (its first 1,000 rows
  are fetched), as Databricks does to display its result, so a gate written as SELECT assert_true(...) raises.
  Python cells run with exec(), in order, in one namespace, as on Databricks.
- --notebook can be given more than once (for 09, 10, 11): the notebooks run in that order in one SparkSession, each
  in a fresh namespace, as separate notebooks attached to one cluster are. The temporary views that one notebook
  creates (its "tables") stay in the session for the next. The run stops at the first cell that fails.
- Local Spark has no Unity Catalog and no Delta, so every table becomes a temporary view of the session:
  - DataFrameWriter.saveAsTable(name)                       -> DataFrame.createOrReplaceTempView(name)
  - CREATE OR REPLACE TABLE <name> [COMMENT '<text>'] AS <query> -> CREATE OR REPLACE TEMP VIEW <name> AS <query>
  - USE ..., CREATE SCHEMA ... and CREATE VOLUME ...         -> skipped
  - SELECT ... and WITH ... queries                          -> run unchanged, except that a table named in full
    as workspace.nps_tourism.<table> (the query files that 11 runs) becomes <table>, the temporary view
  - CREATE OR REPLACE TEMP VIEW <name> AS <query> (09's views) -> run unchanged
  Every statement, from a %sql cell or from spark.sql() in a Python cell, must have one of these forms. Any other
  statement stops the run, so nothing else is rewritten without notice.
- Stand-ins: dbutils.fs.ls() lists a local folder; display() shows nothing and is counted.
- On Windows only: Hadoop cannot list a local folder without its native library (hadoop.dll, not installed), so
  DataFrameReader.csv(<folder>) and DataFrameReader.json(<folder>) read the files of the folder instead, with
  basePath = the folder. Spark reads the same files and still finds the pull_date= partition column. On Linux (CI)
  the folder is read as it is.
- LANDING, EXPORTS, TEST_FLAGS and LOCAL are defined before the first cell: the repository's data/landing,
  <out>/exports, True with --test-flags (else False), and True. With --flags, FLAGS (the precision flags that 08
  reads) is defined too. 09 and 10 read LOCAL and then skip the statements that only Unity Catalog runs (dropping
  and declaring PRIMARY KEY and FOREIGN KEY constraints, column comments, NOT NULL, the information_schema
  read-back); 07 and 08 do not read it. 10 writes its export to EXPORTS, as 07 does; 11 writes its exports to
  EXPORTS/queries.
- gold_park_month (03_gold builds it on Databricks) is a view of its 660 keys and month_start, read from
  docs/week8/a2_inputs/a2_inputs_park_month.csv with usecols, so the visitors column is never loaded. The keys must
  be the 5 parks x 2015-01..2025-12 grid that this script builds. That is all 07 reads from it.
- --table NAME=CSV (repeatable) makes a view of a Gold table that the notebook reads but does not build, with the
  types of STAND_INS. For 08: gold_park_month (it then replaces the keys view), gold_park_month_news and
  gold_park_month_reservations. The view holds exactly the rows of the file, so a test can leave a row out. A file
  whose header names a column twice is refused.
- --all-columns (for 09 and 10): the --table views hold every column of the Databricks table, with the types of
  ALL_COLUMNS, and gold_month_gkg can be given too. For 09: gold_park_month (all 24 columns),
  gold_park_month_reservations, gold_month_gkg and gold_park_month_news. For 10 also the four Silver tables it
  reads: silver_reservations, silver_gdelt_matches, silver_gdelt_files and silver_holidays (tests/check_detail_star.py
  sample writes all eight). Without it the views are as above.
- Private data: silver_reservations is row level (RIDB terms: aggregates only). When it is given with --table, the
  CSV file and --out must both lie in <this repository>/data/work, the git-ignored folder, because Spark's scratch
  files under --out then hold its rows; otherwise the run is refused. Delete <out>/spark_tmp after the run.
- No peek: no held-out news error is computed with real visits before the A1 part 2 result is committed. Before
  Spark starts, every visitors value from 2024-01 in a --table gold_park_month file is compared with the committed
  real value in docs/week8/a2_inputs/a2_inputs_park_month.csv, for equality only: only the count of equal values
  is printed, never a value or an error. The file is parsed for this check exactly as for its view, so both read
  the same column. The run is refused when a value is equal (or the files cannot be compared) and either
  --test-flags is given or the flags file that 08 will read is not docs/week8/a1_part2_score.json of this
  repository, committed at HEAD of the git repository whose root is this repository and unchanged since. So tests
  give 08 synthetic visits from 2024-01.
- --test-flags (tests only) lets 08 read the short test form of the flags or the score file of a test score
  (git_guard false); without it 08 accepts only the score file of a guarded score. 08 then checks the visits of
  its inputs again with news_forecast.require_synthetic_visits().

A view is computed again by each query that reads it, so the CSV files are parsed many times. The numbers are the
same as with tables; only the run is slower.

From the repository root, with Java 17 or 21 (JAVA_HOME):
  uv run --no-project --python 3.12 --with pyspark==4.3.0 --with pandas==2.2.3 --with numpy==2.1.3 \\
      python -I tests/run_notebook_local.py --out <scratch folder>
  uv run ... python -I tests/run_notebook_local.py --notebook databricks/notebooks/08_news_test.py \\
      --table gold_park_month=<csv with synthetic visits from 2024-01> --table gold_park_month_news=<csv> \\
      --table gold_park_month_reservations=<csv> --flags <test flags json> --test-flags --out <scratch folder>
  uv run ... python -I tests/run_notebook_local.py --notebook databricks/notebooks/09_star_schema.py --all-columns \\
      --table gold_park_month=<csv with all 24 columns> --table gold_park_month_reservations=<csv> \\
      --table gold_month_gkg=<csv> --table gold_park_month_news=<csv> --out <scratch folder>
  uv run ... python -I tests/run_notebook_local.py --notebook databricks/notebooks/09_star_schema.py \\
      --notebook databricks/notebooks/10_detail_star.py --all-columns --table <name>=<csv> (the eight tables that
      tests/check_detail_star.py sample writes to data/work/detail_local/<folder>) --out data/work/detail_local/<run>
  The same with a third --notebook databricks/notebooks/11_queries.py runs the query files of databricks/queries on
      the star of the sample (--out under data/work, e.g. data/work/query_local/<run>); tests/check_queries.py
      compare --sample-dir then checks the exported results.
The exports and Spark's scratch files go under --out. Exit code 0 when every cell ran, 1 otherwise (also when the
run is refused).
"""
import argparse
import csv
import os
import re
import subprocess
import sys
import time
import traceback
from collections import Counter, namedtuple
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]  # repository root
PARKS = ["GRCA", "GRSM", "YELL", "YOSE", "ZION"]
FIRST_YEAR, LAST_YEAR = 2015, 2025         # gold_park_month: 132 months, 2015-01..2025-12
# No peek: the committed real visits, the first month whose test visits must be synthetic (A2's first held-out
# month), and the A1 part 2 score file; once that file is committed at HEAD, unchanged, and is the flags file 08
# reads, real visits may enter 08
REAL_VISITS = ROOT / "docs" / "week8" / "a2_inputs" / "a2_inputs_park_month.csv"
FIRST_SYNTHETIC = 202401
SCORE_FILE = "docs/week8/a1_part2_score.json"

NOTEBOOK_HEADER = "# Databricks notebook source"
CELL_SEPARATOR = re.compile(r"^# COMMAND -{10}[ \t]*$", re.M)
SQL_NOTEBOOK_HEADER = "-- Databricks notebook source"
SQL_CELL_SEPARATOR = re.compile(r"^-- COMMAND -{10}[ \t]*$", re.M)
DISPLAY_ROWS = 1000  # rows fetched from a query of a SQL cell, as display() would fetch them
NAME = r"[A-Za-z_][A-Za-z0-9_]*"  # an unqualified table name; a temporary view cannot have a catalog or schema
USE = re.compile(r"USE\s", re.I)
CREATE_SCHEMA_OR_VOLUME = re.compile(r"CREATE\s+(SCHEMA|VOLUME)\s", re.I)
# The COMMENT text, if any, is one literal without quotes or backslashes, so the pattern cannot end inside it
CREATE_TABLE_AS = re.compile(rf"CREATE\s+OR\s+REPLACE\s+TABLE\s+({NAME})(?:\s+COMMENT\s+'[^'\\]*')?\s+AS\s", re.I)
QUERY = re.compile(r"(SELECT|WITH)\s", re.I)
# A star table named in full in a query: local Spark has temporary views only, which have no catalog or schema
QUALIFIED = re.compile(rf"\bworkspace\.nps_tourism\.({NAME})\b", re.I)
CREATE_TEMP_VIEW = re.compile(rf"CREATE\s+OR\s+REPLACE\s+TEMP\s+VIEW\s+{NAME}\s+AS\s", re.I)

# --table stand-ins: the columns that the notebooks read, with the types of the Databricks tables
STAND_INS = {
    "gold_park_month": "park_code STRING, month_key INT, month_start DATE, visitors BIGINT",
    "gold_park_month_news": "park_code STRING, month_key INT, month_start DATE, news_all BIGINT, news_url BIGINT, "
                            "news_all_per_million DOUBLE, news_url_per_million DOUBLE",
    "gold_park_month_reservations": "park_code STRING, month_key INT, month_start DATE, otb_complete INT, "
                                    "camping_otb BIGINT",
}
# --all-columns stand-ins: every column of the Databricks tables, in order, for 09_star_schema, which copies them all
ALL_COLUMNS = {
    "gold_park_month": "park_code STRING, park_name STRING, states STRING, year INT, month INT, month_key INT, "
                       "month_seq INT, month_start DATE, visitors BIGINT, visitors_last_year BIGINT, "
                       "yoy_change_pct DOUBLE, visitors_12m BIGINT, share_of_year DOUBLE, search_index INT, "
                       "tavg_f DOUBLE, tmax_f DOUBLE, tmin_f DOUBLE, prcp_in DOUBLE, snow_in DOUBLE, "
                       "used_backup_station INT, holiday_count BIGINT, three_day_weekend_count BIGINT, "
                       "weekend_days INT, days_in_month INT",
    "gold_park_month_news": STAND_INS["gold_park_month_news"],
    "gold_park_month_reservations": "park_code STRING, month_key INT, month_start DATE, otb_complete INT, "
                                    "camping_otb BIGINT, camping_stays BIGINT, camping_paid0_stays BIGINT, "
                                    "all_otb BIGINT, all_stays BIGINT",
    "gold_month_gkg": "month_key INT, month_start DATE, files_listed BIGINT, files_ok BIGINT, slots INT, "
                      "coverage DOUBLE, records BIGINT",
    # The Silver tables of 05, 07 and 02 that 10_detail_star reads. TIMESTAMP values carry their offset (+00:00).
    "silver_reservations": "reservation_key BIGINT, fiscal_year INT, park_code STRING, facility_id STRING, "
                           "facility_name STRING, product_id STRING, use_type STRING, inventory_type STRING, "
                           "start_date DATE, end_date DATE, number_of_people INT, total_paid DECIMAL(10,2), "
                           "ordered_at TIMESTAMP, ordered_date_utc DATE, family STRING, updated_at TIMESTAMP, "
                           "order_updated_at TIMESTAMP, pull_date DATE, _source_file STRING",
    "silver_gdelt_matches": "record_id STRING, file_ts STRING, file_day DATE, month_key INT, park_code STRING, "
                            "matched_fields STRING, source STRING, url STRING, url_path STRING, url_rule INT, "
                            "tone DOUBLE, themes STRING, shard STRING, pull_date DATE",
    "silver_gdelt_files": "file_ts STRING, file_day DATE, month_key INT, url STRING, expected_bytes BIGINT, "
                          "downloaded_bytes BIGINT, decompressed_bytes BIGINT, md5_ok INT, rows_read BIGINT, "
                          "malformed_rows BIGINT, matched_rows BIGINT, status STRING, error STRING, seconds DOUBLE, "
                          "processed_at STRING, shard STRING, pull_date DATE",
    "silver_holidays": "holiday_date DATE, holiday_name STRING, year INT, month INT, month_key INT, day_of_week INT, "
                       "weekday_name STRING, three_day_weekend INT, weekday_listed STRING, schedule_year INT",
}
# Row-level private tables: their CSV and --out must lie in data/work (git-ignored)
PRIVATE_TABLES = {"silver_reservations"}
WORK = ROOT / "data" / "work"


# ---------------------------------------------------------------------------------------------------------------
# Reading the notebook

def read_sql_cells(path: Path, text: str) -> list[tuple[str, str]]:
    """The cells of a .sql source notebook: '-- MAGIC %md' cells are markdown, every other cell is SQL."""
    cells = []
    for raw in SQL_CELL_SEPARATOR.split(text[len(SQL_NOTEBOOK_HEADER):]):
        lines = [line for line in raw.strip("\n").splitlines() if line.strip()]
        if not lines:
            continue
        magic = [line.startswith("-- MAGIC") for line in lines]
        if not any(magic):
            cells.append(("sql", raw))
            continue
        assert all(magic), f"{path}: a cell mixes '-- MAGIC' lines with SQL:\n{raw[:300]}"
        body = "\n".join(re.sub(r"^-- MAGIC ?", "", line) for line in lines).strip()
        assert body.split()[0] == "%md", f"{path}: magic command {body.split()[0]} is not supported here"
        cells.append(("md", body))
    return cells


def read_cells(path: Path) -> list[tuple[str, str]]:
    """(kind, source) for every cell, in order: kind is 'md', 'sql' or 'python'."""
    text = path.read_text(encoding="utf-8")
    if text.startswith(SQL_NOTEBOOK_HEADER):
        return read_sql_cells(path, text)
    assert text.startswith(NOTEBOOK_HEADER), (
        f"{path}: not a Databricks notebook (no {NOTEBOOK_HEADER!r} or {SQL_NOTEBOOK_HEADER!r} line)")
    cells = []
    for raw in CELL_SEPARATOR.split(text[len(NOTEBOOK_HEADER):]):
        lines = raw.strip("\n").splitlines()
        if not any(line.strip() for line in lines):
            continue
        magic = [line.startswith("# MAGIC") for line in lines if line.strip()]
        if not any(magic):
            cells.append(("python", raw))
            continue
        assert all(magic), f"{path}: a cell mixes '# MAGIC' lines with Python:\n{raw[:300]}"
        body = "\n".join(re.sub(r"^# MAGIC ?", "", line) for line in lines).strip()
        kind = body.split()[0]  # the magic command on the first line: %md or %sql
        if kind == "%md":
            cells.append(("md", body))
        elif kind == "%sql":
            cells.append(("sql", body[len("%sql"):]))
        else:
            raise AssertionError(f"{path}: magic command {kind} is not supported here")
    return cells


def strip_leading_comments(statement: str) -> str:
    """The statement without its leading blank lines and -- comment lines."""
    lines = statement.strip().splitlines()
    while lines and (not lines[0].strip() or lines[0].lstrip().startswith("--")):
        lines.pop(0)
    return "\n".join(lines).strip()


def split_statements(sql: str) -> list[str]:
    """Split the text of a %sql cell at each semicolon that is outside quotes and -- comments."""
    statements, current, quote, i = [], [], None, 0
    while i < len(sql):
        ch = sql[i]
        if quote:                                  # inside '...', "..." or `...`
            current.append(ch)
            if ch == "\\" and i + 1 < len(sql):    # Spark SQL escapes with a backslash inside a literal
                current.append(sql[i + 1])
                i += 1
            elif ch == quote:
                quote = None
        elif ch in "'\"`":
            quote = ch
            current.append(ch)
        elif sql.startswith("--", i):              # a comment runs to the end of the line
            end = sql.find("\n", i)
            end = len(sql) if end < 0 else end
            current.append(sql[i:end])
            i = end - 1
        elif ch == ";":
            statements.append("".join(current))
            current = []
        else:
            current.append(ch)
        i += 1
    statements.append("".join(current))
    return [s for s in statements if strip_leading_comments(s)]


# ---------------------------------------------------------------------------------------------------------------
# What runs in place of Databricks

class Rewriter:
    """Maps each SQL statement to the form local Spark runs, and counts the forms it saw."""

    def __init__(self) -> None:
        self.forms = Counter()

    def rewrite(self, statement: str) -> str | None:
        """The statement to run, or None to skip it. An unknown form raises AssertionError."""
        text = strip_leading_comments(statement)
        if USE.match(text):
            self.forms["USE: skipped"] += 1
            return None
        if CREATE_SCHEMA_OR_VOLUME.match(text):
            self.forms["CREATE SCHEMA/VOLUME: skipped"] += 1
            return None
        m = CREATE_TABLE_AS.match(text)
        if m:
            self.forms["CREATE OR REPLACE TABLE ... [COMMENT ...] AS -> CREATE OR REPLACE TEMP VIEW ... AS"] += 1
            return f"CREATE OR REPLACE TEMP VIEW {m.group(1)} AS\n{text[m.end():]}"
        if QUERY.match(text):
            local, n = QUALIFIED.subn(r"\1", text)
            if n:
                self.forms["SELECT/WITH query: workspace.nps_tourism.<table> -> <table> (temporary view)"] += 1
                return local
            self.forms["SELECT/WITH query: unchanged"] += 1
            return text
        if CREATE_TEMP_VIEW.match(text):
            self.forms["CREATE OR REPLACE TEMP VIEW ... AS: unchanged"] += 1
            return text
        raise AssertionError(f"unknown statement form, not run: {text[:200]!r}")


class LocalSpark:
    """The notebook's `spark`: every sql() statement goes through the Rewriter; everything else is the session."""

    def __init__(self, session, rewriter: Rewriter) -> None:
        self._session = session
        self._rewriter = rewriter

    def sql(self, statement: str, *args, **kwargs):
        text = self._rewriter.rewrite(statement)
        if text is None:
            return self._session.createDataFrame([], "skipped STRING")
        return self._session.sql(text, *args, **kwargs)

    def __getattr__(self, name):
        return getattr(self._session, name)


FileInfo = namedtuple("FileInfo", "path name size modificationTime")  # the fields of dbutils.fs.ls() entries


class LocalFs:
    @staticmethod
    def ls(path: str) -> list[FileInfo]:
        """Like dbutils.fs.ls on a local folder: folder names end with '/'; a missing folder raises."""
        folder = Path(path)
        if not folder.is_dir():
            raise FileNotFoundError(f"dbutils.fs.ls stand-in: no folder {path}")
        entries = []
        for p in sorted(folder.iterdir()):
            slash = "/" if p.is_dir() else ""
            entries.append(FileInfo(p.as_posix() + slash, p.name + slash, 0 if slash else p.stat().st_size,
                                    int(p.stat().st_mtime * 1000)))
        return entries


class LocalDbutils:
    fs = LocalFs()


def gold_park_month_stand_in(session, keys_csv: Path) -> None:
    """gold_park_month as a temporary view of its 660 keys and month_start; the visitors column is never loaded."""
    keys = pd.read_csv(keys_csv, usecols=["park_code", "month_key", "month_start"], dtype=str)
    got = sorted(keys[["park_code", "month_key", "month_start"]].itertuples(index=False, name=None))
    grid = sorted((park, f"{year}{month:02d}", f"{year}-{month:02d}-01")
                  for park in PARKS for year in range(FIRST_YEAR, LAST_YEAR + 1) for month in range(1, 13))
    assert got == grid, f"{keys_csv}: the keys are not the 5 parks x {FIRST_YEAR}-01..{LAST_YEAR}-12 grid"
    rows = [(park, int(key), date.fromisoformat(start)) for park, key, start in got]
    session.createDataFrame(rows, "park_code STRING, month_key INT, month_start DATE") \
        .createOrReplaceTempView("gold_park_month")
    print(f"gold_park_month stand-in: {len(rows)} keys (park_code, month_key, month_start) from {keys_csv}")


def stand_in_text(path: Path, columns: list[str]) -> pd.DataFrame:
    """The given columns of a stand-in CSV file, as text (an empty field stays ''). The view and the no-peek check
    both read a file with this function, so they read the same column. A header that names a column twice is
    refused: pandas would rename the second copy, and a check by name could then read another column."""
    with path.open(encoding="utf-8-sig", newline="") as f:  # -sig: the names pandas sees, without a BOM
        header = next(csv.reader(f), [])
    twice = sorted({c for c in header if header.count(c) > 1})
    assert not twice, f"{path}: the header names these columns more than once: {twice}"
    return pd.read_csv(path, usecols=columns, dtype=str, keep_default_na=False)


def aware_timestamp(text: str) -> datetime:
    """A TIMESTAMP value of a stand-in: ISO 8601 with its offset. A value without one is refused, because PySpark
    would read it in the local time zone of this computer."""
    value = datetime.fromisoformat(text)
    assert value.tzinfo is not None, f"TIMESTAMP {text!r} has no offset such as +00:00"
    return value


def table_stand_in(session, name: str, path: Path, schemas: dict = STAND_INS) -> None:
    """A view of one Gold table from a CSV file, with the columns and types of schemas[name] (STAND_INS, or
    ALL_COLUMNS with --all-columns).

    The file is read as text; an empty field is NULL. Whole numbers must be written without '.0', and a DOUBLE is
    parsed with float(), which gives back exactly the double that pandas wrote. A DECIMAL is parsed with Decimal; a
    TIMESTAMP must carry its offset (2024-01-15T14:03:27.123456+00:00), so it names one instant whatever the time
    zone of this computer."""
    assert name in schemas, f"--table {name}: no stand-in schema; known tables: {sorted(schemas)}"
    fields = [field.split() for field in schemas[name].split(", ")]
    text = stand_in_text(path, [c for c, _ in fields])
    parse = {"STRING": str, "INT": int, "BIGINT": int, "DOUBLE": float, "DATE": date.fromisoformat,
             "DECIMAL(10,2)": Decimal, "TIMESTAMP": aware_timestamp}
    rows = [tuple(None if value == "" else parse[kind](value) for value, (_, kind) in zip(row, fields))
            for row in text[[c for c, _ in fields]].itertuples(index=False, name=None)]
    session.createDataFrame(rows, schemas[name]).createOrReplaceTempView(name)
    print(f"{name} stand-in: {len(rows)} rows ({', '.join(c for c, _ in fields)}) from {path}")


# ---------------------------------------------------------------------------------------------------------------
# No peek: real visits from 2024-01 never reach 08 before the A1 part 2 result is committed

def equal_real_visits(stand_in: Path) -> int | None:
    """How many visitors values from 2024-01 in a gold_park_month stand-in equal the committed real value of the
    same park and month. The stand-in is parsed as its view is (stand_in_text). Equality only: nothing is printed
    here. Any problem (a missing file or column, a column named twice, a field that is not a number) gives None,
    "cannot compare", without its error message, which could quote a visit."""
    try:
        real = {}
        with REAL_VISITS.open(encoding="utf-8", newline="") as f:
            for r in csv.DictReader(f):
                if int(r["month_key"]) >= FIRST_SYNTHETIC and r["visitors"] != "":
                    real[(r["park_code"], int(r["month_key"]))] = float(r["visitors"])
        equal = 0
        text = stand_in_text(stand_in, ["park_code", "month_key", "visitors"])
        for park, key, visitors in text[["park_code", "month_key", "visitors"]].itertuples(index=False, name=None):
            if int(key) >= FIRST_SYNTHETIC and visitors != "" and real.get((park, int(key))) == float(visitors):
                equal += 1
        return equal if real else None
    except Exception:  # noqa: BLE001 - see the docstring
        return None


def same_path(a, b) -> bool:
    return os.path.normcase(str(Path(a).resolve())) == os.path.normcase(str(Path(b).resolve()))


def score_file_committed(flags: Path) -> bool:
    """True when flags, the file that 08 will read, is SCORE_FILE of the git repository whose root is ROOT, committed
    at HEAD and unchanged since (the blob of the working file = the blob at HEAD). Read-only git commands."""
    if not same_path(flags, ROOT / SCORE_FILE):
        return False
    try:
        def git(*args: str) -> str | None:
            r = subprocess.run(["git", "-C", str(ROOT), *args], capture_output=True, text=True)
            return r.stdout.strip() if r.returncode == 0 else None

        top = git("rev-parse", "--show-toplevel")
        if top is None or not same_path(top, ROOT):
            return False  # ROOT is not the root of a git repository
        at_head = git("rev-parse", "--verify", "--quiet", f"HEAD:{SCORE_FILE}")
        return at_head is not None and at_head == git("hash-object", "--", SCORE_FILE)
    except OSError:  # git is not installed
        return False


def no_peek_refusal(tables: dict, test_flags: bool, flags: Path) -> str | None:
    """Why the run is refused, or None when it may start. Only a --table gold_park_month file has visits. flags is
    the precision flags file that 08 will read (--flags, else 08's default docs/week8/a1_part2_score.json)."""
    if "gold_park_month" not in tables:
        return None
    equal = equal_real_visits(Path(tables["gold_park_month"]))
    if equal is None:
        print(f"no-peek check: the visitors from {FIRST_SYNTHETIC} of the gold_park_month stand-in could not be "
              f"compared with {REAL_VISITS}")
    else:
        print(f"no-peek check: {equal} visitors values from {FIRST_SYNTHETIC} in the gold_park_month stand-in equal "
              "the committed real values")
    if equal == 0:
        return None
    if test_flags:
        return (f"--test-flags needs synthetic visits from {FIRST_SYNTHETIC} in every row of the gold_park_month "
                "stand-in")
    if score_file_committed(flags):
        print(f"no-peek check: 08 reads {SCORE_FILE}, committed at HEAD in {ROOT} and unchanged, so real visits may "
              "be used")
        return None
    return (f"the gold_park_month stand-in may hold real visits from {FIRST_SYNTHETIC}, and the flags file that 08 "
            f"reads is not {SCORE_FILE} (the A1 part 2 result) committed at HEAD of a git repository at {ROOT} and "
            "unchanged: no held-out news error is computed with real visits before that result is committed")


# ---------------------------------------------------------------------------------------------------------------

def private_data_refusal(tables: dict, out: str) -> str | None:
    """Why the run is refused, or None. A row-level table may only be read from, and spill into, data/work."""
    private = sorted(name for name in tables if name in PRIVATE_TABLES)
    if not private:
        return None
    outside = [f"--table {name}={tables[name]}" for name in private
               if not Path(tables[name]).resolve().is_relative_to(WORK.resolve())]
    if not Path(out).resolve().is_relative_to(WORK.resolve()):
        outside.append(f"--out {out}")
    if outside:
        return (f"{', '.join(private)} is row level, so its CSV and --out must lie in {WORK} (git-ignored); "
                f"outside it: {outside}")
    return None


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--notebook", action="append", default=[],
                    help="the notebook to run (default: 07_gdelt_news.py); repeat it to run several notebooks in "
                         "order in one SparkSession, each in a fresh namespace")
    ap.add_argument("--landing", default=str(ROOT / "data" / "landing"), help="the landing folder (default: data/landing)")
    ap.add_argument("--keys", default=str(ROOT / "docs" / "week8" / "a2_inputs" / "a2_inputs_park_month.csv"),
                    help="CSV with the 660 keys of gold_park_month (park_code, month_key, month_start)")
    ap.add_argument("--table", action="append", default=[], metavar="NAME=CSV",
                    help=f"a view of a Gold table from a CSV file (repeatable); NAME is one of {sorted(STAND_INS)}, "
                         f"or with --all-columns one of {sorted(ALL_COLUMNS)}")
    ap.add_argument("--all-columns", action="store_true",
                    help="the --table views hold every column of the Databricks table (ALL_COLUMNS), not only the "
                         "columns that 07 and 08 read (STAND_INS); for 09_star_schema and 10_detail_star")
    ap.add_argument("--flags", help="defines FLAGS, the precision flags file that 08 reads")
    ap.add_argument("--test-flags", action="store_true",
                    help="tests only: defines TEST_FLAGS = True, so 08 also accepts the short test form of the flags "
                         "or a test score file; needs synthetic visits from 2024-01 in gold_park_month")
    ap.add_argument("--out", required=True, help="folder for the exports and Spark's scratch files")
    ap.add_argument("--master", default="local[2]")
    ap.add_argument("--driver-memory", default="1g")
    args = ap.parse_args()
    notebooks = [Path(n).resolve() for n in (args.notebook or [ROOT / "databricks" / "notebooks" / "07_gdelt_news.py"])]
    tables = dict(item.split("=", 1) for item in args.table)
    assert len(tables) == len(args.table), f"--table names a table twice: {args.table}"
    # Before Spark starts, so a refused run costs nothing. 08 reads FLAGS, else <its repository>/SCORE_FILE.
    flags = Path(args.flags) if args.flags else notebooks[0].parents[2] / SCORE_FILE
    refusal = no_peek_refusal(tables, args.test_flags, flags) or private_data_refusal(tables, args.out)
    if refusal:
        print(f"REFUSED: {refusal}. Nothing was run.")
        return 1

    out = Path(args.out).resolve()
    exports, scratch = out / "exports", out / "spark_tmp"
    # PySpark writes temp files as <scratch>\spark-<uuid>\pyspark-<uuid>\tmpXXXXXXXX, 100 characters more than the
    # scratch folder. Without long-path support Windows refuses a path of 260 characters or more (seen in a test run
    # as a FileNotFoundError inside createDataFrame), so stop at once with a clear message instead.
    assert os.name != "nt" or len(str(scratch)) <= 155, (
        f"--out is too deep for Windows paths: {scratch} has {len(str(scratch))} characters, at most 155 work")
    exports.mkdir(parents=True, exist_ok=True)
    scratch.mkdir(parents=True, exist_ok=True)
    cells_of = {}
    for notebook in notebooks:
        cells_of[notebook] = read_cells(notebook)
        print(f"{notebook}: {len(cells_of[notebook])} cells "
              f"({dict(Counter(kind for kind, _ in cells_of[notebook]))})")

    # The Python workers use this interpreter (with pandas); Spark's scratch files stay under --out
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["SPARK_LOCAL_DIRS"] = str(scratch)
    from pyspark.sql import SparkSession
    from pyspark.sql.readwriter import DataFrameWriter

    # Spark splits extraJavaOptions at white space, so a scratch path with a space (a repository under
    # "Cloud project", where data/work lies) is quoted; Spark's launcher keeps a quoted value as one option
    tmpdir = scratch.as_posix()
    tmpdir = f'"{tmpdir}"' if re.search(r"\s", tmpdir) else tmpdir
    session = (SparkSession.builder.master(args.master)
               .appName("run_notebook_local")
               .config("spark.driver.memory", args.driver_memory)
               .config("spark.sql.shuffle.partitions", "4")  # 200 by default: slow for a few small groups on a laptop
               .config("spark.ui.enabled", "false")
               .config("spark.sql.warehouse.dir", (scratch / "warehouse").as_posix())
               .config("spark.driver.extraJavaOptions", f"-Djava.io.tmpdir={tmpdir}")
               .getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    print("spark", session.version, "| pandas", pd.__version__, "| master", args.master,
          "| driver memory", args.driver_memory)

    rewriter = Rewriter()
    display_calls = []

    def save_as_temp_view(writer, name, *_args, **_kwargs):
        """Stand-in for DataFrameWriter.saveAsTable: the DataFrame becomes a temporary view."""
        assert re.fullmatch(NAME, name), f"saveAsTable({name!r}): only unqualified names can become a view"
        writer._df.createOrReplaceTempView(name)
        rewriter.forms["saveAsTable -> createOrReplaceTempView"] += 1

    def display(obj, *_args, **_kwargs):
        """Stand-in for Databricks display(): shows nothing, only counts the call."""
        display_calls.append(type(obj).__name__)
        print(f"[display() stand-in: a {type(obj).__name__}, not shown]")

    DataFrameWriter.saveAsTable = save_as_temp_view
    if os.name == "nt":
        from pyspark.sql.readwriter import DataFrameReader
        read_csv = DataFrameReader.csv

        read_json = DataFrameReader.json

        def of_folder_files(read, kind):
            """Windows stand-in for csv(<folder>) or json(<folder>): the files of the folder, as Spark would list them."""
            def reader_of_files(reader, path, *args, **kwargs):
                if isinstance(path, str) and Path(path).is_dir():
                    folder = Path(path)
                    # Spark skips files and folders whose names start with _ or . when it lists a folder
                    files = [p.as_posix() for p in sorted(folder.rglob("*"))
                             if p.is_file()
                             and not any(part.startswith(("_", ".")) for part in p.relative_to(folder).parts)]
                    rewriter.forms[f"DataFrameReader.{kind}(folder) -> {kind}(files of the folder), Windows only"] += 1
                    return read(reader.option("basePath", folder.as_posix()), files, *args, **kwargs)
                return read(reader, path, *args, **kwargs)
            return reader_of_files

        csv_of_folder_files = of_folder_files(read_csv, "csv")
        DataFrameReader.json = of_folder_files(read_json, "json")

        DataFrameReader.csv = csv_of_folder_files
    if "gold_park_month" not in tables:
        gold_park_month_stand_in(session, Path(args.keys))
    for name, path in tables.items():
        table_stand_in(session, name, Path(path), ALL_COLUMNS if args.all_columns else STAND_INS)

    def fresh_namespace() -> dict:
        """The globals a notebook starts with: the stand-ins and the values defined before its first cell."""
        namespace = {
            "__name__": "__main__",
            "spark": LocalSpark(session, rewriter),
            "dbutils": LocalDbutils(),
            "display": display,
            "LANDING": Path(args.landing).resolve().as_posix(),
            "EXPORTS": exports.as_posix(),
            "TEST_FLAGS": args.test_flags,
            "LOCAL": True,
        }
        if args.flags:
            namespace["FLAGS"] = Path(args.flags).resolve().as_posix()
        return namespace

    status = 0
    started = time.time()
    try:
        for notebook, cells in cells_of.items():
            if len(cells_of) > 1:
                print(f"\n########## {notebook.name} ##########", flush=True)
            namespace = fresh_namespace()
            os.chdir(notebook.parent)  # the notebook finds the repository as Path.cwd().parents[1], as on Databricks
            for i, (kind, source) in enumerate(cells, 1):
                if kind == "md":
                    continue
                print(f"\n===== cell {i} ({kind}) =====", flush=True)
                t0 = time.time()
                try:
                    if kind == "sql":
                        for statement in split_statements(source):
                            result = namespace["spark"].sql(statement)
                            if QUERY.match(strip_leading_comments(statement)):
                                result.take(DISPLAY_ROWS)  # Databricks runs the query to display it
                    else:
                        exec(compile(source, f"{notebook.name}, cell {i}", "exec"), namespace)
                except Exception:  # noqa: BLE001 - report the failing cell and stop, as Run all does
                    traceback.print_exc(file=sys.stdout)
                    where = f"{notebook.name} cell" if len(cells_of) > 1 else "cell"
                    print(f"\nFAILED in {where} {i} ({kind}); the cells after it were not run")
                    status = 1
                    break
                print(f"----- cell {i}: {time.time() - t0:.1f} s", flush=True)
            if status:
                break
    finally:
        print("\n===== summary =====")
        print(f"{'all cells ran' if status == 0 else 'stopped by an error'} in {time.time() - started:.0f} s")
        for form, n in sorted(rewriter.forms.items()):
            print(f"  {n:>3}  {form}")
        print(f"  display() calls: {len(display_calls)}")
        for f in sorted(exports.rglob("*.csv")):
            rows = sum(1 for _ in f.open(encoding="utf-8")) - 1
            print(f"  export {f.relative_to(exports).as_posix()}: {rows} rows, {f.stat().st_size:,} bytes")
        for f in sorted(exports.rglob("*.zip")):
            print(f"  export {f.relative_to(exports).as_posix()}: {f.stat().st_size:,} bytes")
        session.stop()
    return status


if __name__ == "__main__":
    sys.exit(main())
