# Databricks notebook source
# MAGIC %md
# MAGIC # 00 Setup: schema, Volume, and landing files
# MAGIC
# MAGIC Run this notebook from the Git folder. It creates `workspace.nps_tourism` and its `landing` and `exports`
# MAGIC Volumes, then copies every file under the repository's `data/landing/` into the landing Volume, keeping the
# MAGIC `<source>/pull_date=YYYY-MM-DD/` layout that `01_bronze` expects. Safe to rerun: files are overwritten.
# MAGIC The exports Volume is created here so that 04, 05 and 07, which run at the same time in the job, find it.

# COMMAND ----------

import shutil
import sys
from collections import Counter
from pathlib import Path

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.nps_tourism")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.nps_tourism.landing")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.nps_tourism.exports")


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


REPO_LANDING = find_repo_root("databricks/notebooks", "data/landing") / "data" / "landing"
VOLUME = Path("/Volumes/workspace/nps_tourism/landing")

# COMMAND ----------

per_source = Counter()
for src in sorted(REPO_LANDING.rglob("*")):
    if src.is_file():
        rel = src.relative_to(REPO_LANDING)
        dst = VOLUME / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src, dst)
        per_source[rel.parts[0]] += 1

for source, n in sorted(per_source.items()):
    print(f"{source}: {n} files")
print(sum(per_source.values()), "files copied to", VOLUME)
