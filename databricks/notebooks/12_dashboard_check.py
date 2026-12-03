# Databricks notebook source
# MAGIC %md
# MAGIC # 12 Dashboard check: the datasets of the AI/BI dashboard, run and compared
# MAGIC
# MAGIC The AI/BI dashboard `databricks/dashboard/nps_tourism.lvdash.json` reads ten datasets: the seven SQL files
# MAGIC of `databricks/dashboard/datasets/` and the queries q02, q03 and q07 of `databricks/queries/`.
# MAGIC `src/dashboard_build.py` builds the dashboard file from them. This notebook runs in four steps:
# MAGIC 1. **Build and validate**: builds the dashboard in memory from the files of this Git folder and checks it with
# MAGIC    `validate()` (datasets, fields, layout, the Park filter, no e-mail address, path or id).
# MAGIC 2. **Run and check**: runs each dataset query once, on the star of `09_star_schema` and `10_detail_star` and
# MAGIC    on the forecast test summaries of `06_forecast_test` and `08_news_test`, and compares every result with the
# MAGIC    committed files and recorded totals (`src/dashboard_results.py`): `fact_park_day.csv`,
# MAGIC    `a2_inputs_park_month.csv`, the committed results of q02, q03 and q07, `a2_forecast_summary.csv`,
# MAGIC    `news_forecast_summary.csv`, and the totals of `10_detail_star`. The smallest park x Pacific hour count must
# MAGIC    be at least 10. A failed check stops the run before any file is written.
# MAGIC 3. **Export**: each result is written to `/Volumes/workspace/nps_tourism/exports/dashboard/<dataset>.csv` and
# MAGIC    read back, then `dashboard.zip` with all ten.
# MAGIC 4. **File check**: if the committed `.lvdash.json` can be read as a file here, it must equal the build. It comes
# MAGIC    last, so that the datasets are checked and exported in any case.
# MAGIC
# MAGIC Run it after `11_queries`, from the Git folder, with **Run all**: every cell relies on the first one. Safe to
# MAGIC rerun: the files are overwritten. Every result is an aggregate (totals, counts per table, park-day, park-month,
# MAGIC park x Pacific hour, park x cut-off, park, park x signal); `fact_reservation` is read only through `COUNT` and
# MAGIC `GROUP BY`.

# COMMAND ----------

import importlib
import io
import sys
import time
import zipfile
from pathlib import Path

import pandas as pd
from pyspark.sql import types as T

spark.sql("USE workspace.nps_tourism")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.nps_tourism.exports")

EXPORTS = Path(globals().get("EXPORTS", "/Volumes/workspace/nps_tourism/exports"))
OUT = EXPORTS / "dashboard"
ZIP = OUT / "dashboard.zip"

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


ROOT = find_repo_root("databricks/notebooks", "databricks/dashboard/datasets", "src/dashboard_build.py")
sys.path.insert(0, str(ROOT / "src"))
import dashboard_build  # noqa: E402
import dashboard_results  # noqa: E402

# A session opened before the last Pull would otherwise keep the old code. Assigned, so that the cell does not
# display the module, whose path names the user folder
dashboard_build = importlib.reload(dashboard_build)
dashboard_results = importlib.reload(dashboard_results)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build and validate

# COMMAND ----------

dashboard = dashboard_build.build(ROOT)
problems = dashboard_build.validate(dashboard, ROOT)
assert not problems, "the dashboard does not pass validate():\n" + "\n".join(problems)
widgets = sum(len(page["layout"]) for page in dashboard["pages"])
print(f"built from this Git folder: {len(dashboard['datasets'])} datasets, {len(dashboard['pages'])} pages, "
      f"{widgets} widgets; validate(): no problem")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run and check
# MAGIC
# MAGIC Each dataset query runs once and its result is turned into CSV text in memory, the form a downloaded file has.
# MAGIC Integer columns stay whole numbers (`toPandas()` would turn an integer column with NULLs into floats).
# MAGIC Nothing is written in this step.

# COMMAND ----------

INTEGER_TYPES = (T.ByteType, T.ShortType, T.IntegerType, T.LongType)
queries = {d["name"]: "".join(d["queryLines"]) for d in dashboard["datasets"]}
csv_texts, row_counts, seconds = {}, {}, {}
for d in dashboard_build.DATASETS:
    t0 = time.time()
    df = spark.sql(queries[d.name])
    pdf = df.toPandas()
    for field in df.schema.fields:
        if isinstance(field.dataType, INTEGER_TYPES):
            pdf[field.name] = pdf[field.name].astype("Int64")
    seconds[d.name] = time.time() - t0
    assert tuple(pdf.columns) == d.columns, f"{d.name}: columns {list(pdf.columns)}, declared {list(d.columns)}"
    assert d.rows[0] <= len(pdf) <= d.rows[1], f"{d.name}: {len(pdf)} rows, expected {d.rows[0]} to {d.rows[1]}"
    csv_texts[d.name] = pdf.to_csv(index=False, lineterminator="\n")
    row_counts[d.name] = len(pdf)
    print(f"{d.name}: {len(pdf):,} rows x {len(pdf.columns)} columns in {seconds[d.name]:.1f} s")

lines, problems = dashboard_results.compare(csv_texts, ROOT)
print()
for line in lines:
    print(line)
assert not problems, "the dataset results differ from the committed files:\n" + "\n".join(problems)
print(f"\nEvery check passed for the {len(csv_texts)} datasets: nothing has been written yet")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Export: one CSV per dataset and `dashboard.zip`
# MAGIC
# MAGIC Same rules as `11_queries`: one header row, NULL as an empty field, integer columns without `.0`, `\n` line
# MAGIC ends, each file read back. The folder `exports/dashboard/` then holds exactly one CSV per dataset and
# MAGIC `dashboard.zip` with all of them.

# COMMAND ----------

OUT.mkdir(parents=True, exist_ok=True)
names = {f"{name}.csv" for name in csv_texts}
for old in sorted(OUT.glob("*.csv")):
    if old.name not in names:
        old.unlink()
        print(f"deleted {old.name}: no dataset of that name")

for name, text in csv_texts.items():
    path = OUT / f"{name}.csv"
    path.write_bytes(text.encode("utf-8"))
    assert path.read_bytes() == text.encode("utf-8"), f"{path.name}: the file read back differs"

# The zip is built in memory and written in one piece: a Volume does not support the seeks of an open zip file
buffer = io.BytesIO()
with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as z:
    for name in csv_texts:
        z.writestr(f"{name}.csv", (OUT / f"{name}.csv").read_bytes())
ZIP.write_bytes(buffer.getvalue())
with zipfile.ZipFile(ZIP) as z:
    assert z.testzip() is None, f"{ZIP}: a member is damaged"
    assert sorted(z.namelist()) == sorted(names), f"{ZIP}: members {sorted(z.namelist())}"
    for member in z.namelist():
        assert z.read(member) == (OUT / member).read_bytes(), f"{ZIP}: {member} differs from the CSV file"
print(f"{ZIP}: {len(names)} CSV files, {ZIP.stat().st_size:,} bytes, read back")

print(f"\n{'dataset':<24} {'rows':>6} {'seconds':>8}  file")
for name in csv_texts:
    path = OUT / f"{name}.csv"
    print(f"{name:<24} {row_counts[name]:>6,} {seconds[name]:>8.1f}  {path} ({path.stat().st_size:,} bytes)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Download and compare
# MAGIC
# MAGIC 1. In the left sidebar, click **Catalog**, then open **workspace > nps_tourism > Volumes > exports > dashboard**.
# MAGIC 2. For `dashboard.zip`, click the kebab menu (three dots), then **Download file**. If the browser adds ` (1)` to
# MAGIC    the name, rename the file back.
# MAGIC 3. From the repository root, run the same comparison on the laptop, with `<folder>` the folder that holds the
# MAGIC    zip. The last line must be `RESULT: the 10 dataset results match`:
# MAGIC
# MAGIC    ```
# MAGIC    uv run --no-project --python 3.12 --with pandas==2.2.3 python -I tests/check_dashboard.py compare --results <folder>/dashboard.zip
# MAGIC    ```
# MAGIC
# MAGIC The CSV files are aggregates and can be committed under `docs/star_runs/dashboard/`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## File check
# MAGIC
# MAGIC The committed `.lvdash.json` must be the build of the sources above. If the file cannot be read here, the cell
# MAGIC prints so; CI (`tests/check_dashboard.py structure`) compares it with a build in any case. A difference means
# MAGIC the file was changed in the workspace or a Pull is missing: do not open the Git-folder `.lvdash.json` in the
# MAGIC dashboard editor; discard such a change in the Git dialog, then Pull.

# COMMAND ----------

committed = ROOT / "databricks" / "dashboard" / "nps_tourism.lvdash.json"
try:
    committed_bytes = committed.read_bytes()
except OSError as e:
    committed_bytes = None
    print(f"nps_tourism.lvdash.json cannot be read as a file here ({type(e).__name__}); "
          "tests/check_dashboard.py structure compares it with a build in CI")
if committed_bytes is not None:
    assert committed_bytes == dashboard_build.render(dashboard).encode("utf-8"), (
        "nps_tourism.lvdash.json differs from a build of the sources in this Git folder "
        "(the datasets above are checked and exported)")
    print("nps_tourism.lvdash.json equals the build")
