# Databricks notebook source
# MAGIC %md
# MAGIC # 11 Queries: the project questions, answered by the star
# MAGIC
# MAGIC Runs every query in `databricks/queries/` on the star of `09_star_schema` and `10_detail_star`, shows each
# MAGIC result, and exports the results for the presentation. Each `.sql` file holds one Spark SQL query that reads only
# MAGIC the 13 star tables, by their full names (`workspace.nps_tourism.<table>`), so that the same file can also be used
# MAGIC unchanged in the SQL editor or as the dataset of an AI/BI dashboard (not tried there yet). `docs/queries.md`
# MAGIC explains each query and its result.
# MAGIC
# MAGIC | File | Question |
# MAGIC | --- | --- |
# MAGIC | `q01_fiscal_year_recovery` | Through the 2020 closures and after, did camping and news move with visits, year by year? |
# MAGIC | `q02_otb_lead_times` | How far ahead do camping reservations anticipate a month's visits? |
# MAGIC | `q03_release_rush` | When are campsites booked? The busiest hour of the day and of the month, in Pacific time |
# MAGIC | `q04_lead_time_percentiles` | How far ahead are campsites booked, and did it change after 2020? |
# MAGIC | `q05_program_mix` | What is inside "all reservations"? The program mix per park and fiscal year, next to the visits |
# MAGIC | `q06_news_spike_bookings` | Are news spikes about a park followed by more bookings? |
# MAGIC | `q07_signal_comparison` | Once seasonality is removed, which signal moves with visits, and how much does news add? |
# MAGIC | `q08_holiday_night_occupancy` | (Spare) Do weekends and holiday weekends fill the campgrounds? |
# MAGIC
# MAGIC The notebook runs in two steps:
# MAGIC 1. **Run and check**: each file is checked first (one statement; every table it reads is one of the 13 star
# MAGIC    tables, named in full; no Bronze, Silver or Gold table). Then the query runs once, its result is collected
# MAGIC    and checked (at most 200 rows, unique column names, no column named like a row-level column of
# MAGIC    `fact_reservation` or `fact_news_match`: a check of the names, not of the values), and the result is
# MAGIC    displayed. A failed check stops the run before any file is written.
# MAGIC 2. **Export**: each result is written to `/Volumes/workspace/nps_tourism/exports/queries/<file>.csv` and read
# MAGIC    back, then `queries.zip` with all the CSV files is written and read back. One line per query sums up the run.
# MAGIC
# MAGIC Run it after `09_star_schema` and `10_detail_star`, from the Git folder (it reads the `.sql` files of the
# MAGIC repository), with **Run all**: every cell relies on the first one. Safe to rerun: the files are overwritten.
# MAGIC The results are aggregates: per park, park x fiscal year, park x cut-off, park x response or park x season x
# MAGIC night type; `q05` also names the busiest non-camping facility of each park and year, a public Recreation.gov
# MAGIC name. `fact_reservation` is row level and private: no query returns its rows.

# COMMAND ----------

import io
import re
import sys
import time
import zipfile
from pathlib import Path

import pandas as pd
from pyspark.sql import types as T

spark.sql("USE workspace.nps_tourism")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.nps_tourism.exports")

# tests/run_notebook_local.py defines EXPORTS before it runs this cell, as for 07, 08 and 10
EXPORTS = Path(globals().get("EXPORTS", "/Volumes/workspace/nps_tourism/exports"))
OUT = EXPORTS / "queries"
ZIP = OUT / "queries.zip"

def find_repo_root(*markers):
    """The root of the Git folder: the first candidate folder that holds every marker path.
    Run by hand, the working directory is this notebook's folder. In a job task on serverless the working
    directory is not guaranteed, so the notebook's own workspace path and sys.path are tried as well.
    The error message names no absolute path: it would show the user folder on the run page."""
    candidates = [Path.cwd().parent.parent]
    try:
        nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
        nb_path = nb_path if nb_path.startswith("/Workspace") else "/Workspace" + nb_path
        candidates.append(Path(nb_path).parents[2])  # <root>/databricks/notebooks/<notebook>
    except Exception:  # no dbutils (a local run) or no notebook context
        pass
    candidates += [Path(p) for p in sys.path if p]
    for candidate in candidates:
        if all((candidate / marker).exists() for marker in markers):
            return candidate
    raise FileNotFoundError(f"No folder with {', '.join(markers)} was found. Run this notebook from the Git folder.")


QUERIES = find_repo_root("databricks/notebooks", "databricks/queries") / "databricks" / "queries"

# The tables of 09_star_schema and 10_detail_star: the only tables a query may read
STAR_TABLES = {
    "dim_park", "dim_month", "fact_park_month", "fact_park_month_reservations", "fact_month_gkg",
    "fact_park_month_news",                                                                  # 09
    "dim_date", "dim_time_of_day", "dim_facility", "fact_reservation", "fact_news_match", "fact_gkg_file",
    "fact_park_day",                                                                         # 10
}
# Result columns that would hold the value of one reservation (or of one news match): the row-level columns of
# fact_reservation and fact_news_match, and the Silver names of the same values. No result may have one. A guard
# by name: "nights" is left out, because q08 names its count of nights so.
ROW_LEVEL_COLUMNS = {
    "reservation_key", "start_date_key", "order_date_key", "order_time_key", "lead_days", "is_otb",
    "number_of_people", "total_paid", "product_id", "inventory_type", "use_type",
    "ordered_at", "ordered_date_utc", "start_date", "end_date", "record_id", "url",
}
MAX_ROWS = 200  # small enough to commit as CSV and to show on a slide
# For information: the row counts of the full-scale recomputation (tests/check_queries.py expect, data of
# 2026-12-01). Printed next to the counts of this run, not asserted: new data can change them.
FULL_SCALE_ROWS = {
    "q01_fiscal_year_recovery": 50, "q02_otb_lead_times": 30, "q03_release_rush": 5,
    "q04_lead_time_percentiles": 44, "q05_program_mix": 50, "q06_news_spike_bookings": 10,
    "q07_signal_comparison": 5, "q08_holiday_night_occupancy": 49,
}

missing = sorted(t for t in STAR_TABLES if not spark.catalog.tableExists(t))
assert not missing, f"star tables not found: {missing}. Run 09_star_schema, then 10_detail_star, then this notebook"
print(f"The {len(STAR_TABLES)} star tables of 09 and 10 exist")
print("ANSI mode (spark.sql.ansi.enabled):", spark.conf.get("spark.sql.ansi.enabled"),
      "- every division in the queries is guarded with NULLIF or has a positive denominator")


def code_only(text: str) -> str:
    """The SQL text without its -- and /* */ comments (quotes are respected), for the checks below."""
    out, i, quote = [], 0, None
    while i < len(text):
        ch = text[i]
        if quote:
            out.append(ch)
            if ch == "\\" and i + 1 < len(text):
                out.append(text[i + 1])
                i += 1
            elif ch == quote:
                quote = None
        elif ch in "'\"`":
            quote = ch
            out.append(ch)
        elif text.startswith("--", i):
            end = text.find("\n", i)
            i = (len(text) if end < 0 else end) - 1
        elif text.startswith("/*", i):
            end = text.find("*/", i + 2)
            assert end >= 0, "a /* comment is not closed"
            i = end + 1
            out.append(" ")
        else:
            out.append(ch)
        i += 1
    return "".join(out)


def check_text(name: str, text: str) -> list[str]:
    """Checks one query file before it runs and returns the star tables it reads."""
    code = code_only(text)
    assert code.strip(), f"{name}: no SQL in the file"
    assert ";" not in code, f"{name}: one statement per file, without a semicolon"
    assert re.match(r"\s*(WITH|SELECT)\s", code, re.I), f"{name}: the file must hold one SELECT or WITH query"
    assert not re.search(r"\b(bronze|silver|gold)_\w+", code, re.I), f"{name}: reads a Bronze, Silver or Gold table"
    tables = re.findall(r"\bworkspace\.nps_tourism\.([A-Za-z_][A-Za-z0-9_]*)", code)
    assert tables and set(tables) <= STAR_TABLES, f"{name}: reads {sorted(set(tables) - STAR_TABLES)}, not star tables"
    # Every FROM or JOIN names a star table in full, a CTE of the query, or opens a subquery
    ctes = set(re.findall(r"(?:\bWITH|,)\s*([A-Za-z_][A-Za-z0-9_]*)\s+AS\s*\(", code, re.I))
    for target in re.findall(r"\b(?:FROM|JOIN)\s+([A-Za-z_][A-Za-z0-9_.]*)", code, re.I):
        assert target.lower().startswith("workspace.nps_tourism.") or target in ctes, (
            f"{name}: FROM/JOIN {target} is neither a star table named in full nor a CTE of the query")
    return sorted(set(tables))


files = sorted(QUERIES.glob("*.sql"))
assert files, "no .sql file in databricks/queries"
texts, read = {}, {}
for path in files:
    texts[path.stem] = path.read_text(encoding="utf-8").strip().rstrip(";").rstrip()
    read[path.stem] = check_text(path.stem, texts[path.stem])
    print(f"{path.stem}: reads {', '.join(read[path.stem])}")
print(f"{len(files)} query files in databricks/queries: each is one query on the star tables only")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run and check
# MAGIC
# MAGIC Each query runs once; its result is collected, checked and displayed. Nothing is written in this step.
# MAGIC Integer columns stay whole numbers (`toPandas()` would turn an integer column with NULLs into floats).

# COMMAND ----------

INTEGER_TYPES = (T.ByteType, T.ShortType, T.IntegerType, T.LongType)


def question(text: str) -> str:
    """The question of a query file: its "-- Question:" header line and the lines that continue it."""
    lines, found = [], False
    for line in text.splitlines():
        if line.startswith("-- Question:"):
            found = True
            lines.append(line[len("-- Question:"):].strip())
        elif found and re.match(r"--\s{6,}\S", line):
            lines.append(line[2:].strip())
        elif found:
            break
    return " ".join(lines) if found else "(no Question line in the header)"


results, seconds = {}, {}
for name, text in texts.items():
    t0 = time.time()
    df = spark.sql(text)
    pdf = df.toPandas()
    for field in df.schema.fields:
        if isinstance(field.dataType, INTEGER_TYPES):
            pdf[field.name] = pdf[field.name].astype("Int64")
    seconds[name] = time.time() - t0

    columns = list(pdf.columns)
    row_level = sorted({c.lower() for c in columns} & ROW_LEVEL_COLUMNS)
    assert len(pdf) <= MAX_ROWS, f"{name}: {len(pdf)} rows, more than {MAX_ROWS}: not a small aggregate"
    assert len(set(columns)) == len(columns), f"{name}: a column name repeats: {columns}"
    assert not row_level, f"{name}: columns {row_level} are named like row-level columns"
    results[name] = pdf

    print(f"\n{name}: {question(text)}")
    full = FULL_SCALE_ROWS.get(name)
    print(f"{len(pdf)} rows x {len(columns)} columns in {seconds[name]:.1f} s"
          + (f" (full-scale recomputation: {full} rows)" if full is not None else "")
          + ("; WARNING: the result is empty" if len(pdf) == 0 else "") + "; checks passed")
    display(pdf)

print(f"\nEvery check passed for the {len(results)} queries: nothing has been written yet")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Export: one CSV per query and `queries.zip`
# MAGIC
# MAGIC Same rules as `05_reservations`, `07_gdelt_news` and `10_detail_star`: one header row, NULL as an empty field,
# MAGIC integer columns without `.0`, `\n` line ends, and each file read back against the collected result. The folder
# MAGIC `exports/queries/` then holds exactly one CSV per query file (a CSV left from a query file that no longer
# MAGIC exists is deleted) and `queries.zip` with all of them, for a one-click download.

# COMMAND ----------

OUT.mkdir(parents=True, exist_ok=True)
names = {f"{name}.csv" for name in results}
for old in sorted(OUT.glob("*.csv")):
    if old.name not in names:
        old.unlink()
        print(f"deleted {old.name}: no query file of that name")

for name, pdf in results.items():
    path = OUT / f"{name}.csv"
    pdf.to_csv(path, index=False, lineterminator="\n")
    # Read the file back as text: same columns in the same order, same row count,
    # and an empty field exactly where the result has NULL
    check = pd.read_csv(path, dtype=str, keep_default_na=False)
    file_nulls = {c: int((check[c] == "").sum()) for c in check.columns}
    result_nulls = {c: int(pdf[c].isna().sum()) for c in pdf.columns}
    assert list(check.columns) == list(pdf.columns), f"{path.name}: column names or order differ from the result"
    assert len(check) == len(pdf), f"{path.name}: row count differs from the result"
    assert file_nulls == result_nulls, f"{path.name}: NULL counts differ: file {file_nulls}, result {result_nulls}"

# The zip is built in memory and written in one piece: a Volume does not support the seeks of an open zip file
buffer = io.BytesIO()
with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as z:
    for name in results:
        z.writestr(f"{name}.csv", (OUT / f"{name}.csv").read_bytes())
ZIP.write_bytes(buffer.getvalue())
with zipfile.ZipFile(ZIP) as z:
    assert z.testzip() is None, f"{ZIP}: a member is damaged"
    assert sorted(z.namelist()) == sorted(names), f"{ZIP}: members {sorted(z.namelist())}"
    for member in z.namelist():
        assert z.read(member) == (OUT / member).read_bytes(), f"{ZIP}: {member} differs from the CSV file"
print(f"{ZIP}: {len(names)} CSV files, {ZIP.stat().st_size:,} bytes, read back")

print(f"\n{'query':<30} {'rows':>5} {'columns':>8} {'seconds':>8}  file")
for name, pdf in results.items():
    path = OUT / f"{name}.csv"
    print(f"{name:<30} {len(pdf):>5} {len(pdf.columns):>8} {seconds[name]:>8.1f}  {path} ({path.stat().st_size:,} bytes)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Download and compare
# MAGIC
# MAGIC 1. In the left sidebar, click **Catalog**, then open **workspace > nps_tourism > Volumes > exports > queries**.
# MAGIC 2. For `queries.zip`, click the kebab menu (three dots), then **Download file**. If the browser adds ` (1)` to
# MAGIC    the name, rename the file back.
# MAGIC 3. From the repository root, compare the results with an independent recomputation from the private pull,
# MAGIC    `data/landing` and the committed exports (DuckDB and pandas, not the query text), with `<folder>` the folder
# MAGIC    that holds the zip. The last line must be `RESULT: the 8 query results match the recomputation`:
# MAGIC
# MAGIC    ```
# MAGIC    uv run --no-project --python 3.12 --with duckdb==2.0.0 --with pandas==2.2.3 --with numpy==2.1.3 python -I tests/check_queries.py compare --results <folder>/queries.zip
# MAGIC    ```
# MAGIC
# MAGIC The CSV files are aggregates and can be committed (for example under `docs/star_runs/queries/`) and shown on the
# MAGIC slides. To use a query in an AI/BI dashboard, paste the text of its `.sql` file as a dataset query.
