# Databricks notebook source
# MAGIC %md
# MAGIC # Job run report: one run of the pipeline Job, as a file that can be committed
# MAGIC
# MAGIC Run this notebook by hand with **Run all** after a run of the job `nps_tourism_pipeline` has finished, before
# MAGIC the next Pull of the Git folder. It reads the run through the Jobs API (the `databricks-sdk` that serverless
# MAGIC notebooks come with) and writes two files to `/Volumes/workspace/nps_tourism/exports/job_runs/`:
# MAGIC `run_<run_id>_r<repairs>.md` (a table) and `.json` (the same values).
# MAGIC
# MAGIC Per task: its key, the notebook file name, the tasks it waited for, the result, the start and end time (UTC) and
# MAGIC the seconds it ran. Per run: the result, how it was started, the start and end time and the seconds between them
# MAGIC (after a repair, the time before the repair is included), the number of repairs, the most tasks that ran at the
# MAGIC same time (last attempt of each task), and the commit and branch of the Git folder when this report ran (the job
# MAGIC runs the notebooks of the Git folder, so a Pull between the run and this report would make the commit wrong).
# MAGIC
# MAGIC Left out on purpose, because the repository is public: user names, the job name as the workspace shows it (it
# MAGIC carries the user's short name), notebook paths (they carry the user folder), the workspace address, run page
# MAGIC links and error messages (they can quote paths). Before anything is written, the notebook checks that the
# MAGIC output holds no `@`, no workspace address and not the user's short name.
# MAGIC
# MAGIC Leave the widget `run_id` empty for the newest finished run of the job, or enter a run ID.

# COMMAND ----------

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from databricks.sdk import WorkspaceClient

JOB_NAME = "nps_tourism_pipeline"  # the name in databricks/jobs/nps_pipeline.job.yml, before the dev prefix
JOB_TAG = ("project", "nps_tourism")
# tests/check_job_report.py defines W (a stand-in client), OUT and RUN_ID before it runs this cell
w = globals().get("W") or WorkspaceClient()
OUT = Path(globals().get("OUT", "/Volumes/workspace/nps_tourism/exports/job_runs"))
if "dbutils" in globals():
    dbutils.widgets.text("run_id", "", "Run ID (empty: the newest finished run)")
    RUN_ID = dbutils.widgets.get("run_id").strip()
else:
    RUN_ID = str(globals().get("RUN_ID", "")).strip()


def find_repo_root(*markers):
    """The root of the Git folder: the first candidate folder that holds every marker path.
    Run by hand, the working directory is this notebook's folder. On serverless it is not guaranteed, so the
    notebook's own workspace path and sys.path are tried as well. The error message names no absolute path."""
    candidates = [Path.cwd().parent.parent]
    try:
        nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
        nb_path = nb_path if nb_path.startswith("/Workspace") else "/Workspace" + nb_path
        candidates.append(Path(nb_path).parents[2])  # <root>/databricks/jobs/<notebook>
    except Exception:  # no dbutils (a local run) or no notebook context
        pass
    candidates += [Path(p) for p in sys.path if p]
    for candidate in candidates:
        if all((candidate / marker).exists() for marker in markers):
            return candidate
    raise FileNotFoundError(f"No folder with {', '.join(markers)} was found. Run this notebook from the Git folder.")


ROOT = find_repo_root("databricks/notebooks", "databricks/jobs")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Find the job and the run

# COMMAND ----------

jobs = [j for j in w.jobs.list()
        if j.settings and (j.settings.name or "").endswith(JOB_NAME)
        and (j.settings.tags or {}).get(JOB_TAG[0]) == JOB_TAG[1]]
assert len(jobs) == 1, (f"expected one job named ...{JOB_NAME} with the tag {JOB_TAG[0]}={JOB_TAG[1]}, found {len(jobs)}: "
                        "deploy the bundle first (databricks.yml)")
job_id = jobs[0].job_id

if RUN_ID:
    run_id = int(RUN_ID)
else:
    newest = next(iter(w.jobs.list_runs(job_id=job_id, completed_only=True, limit=1)), None)  # newest first
    assert newest, "the job has no finished run yet"
    run_id = newest.run_id
run = w.jobs.get_run(run_id, include_history=True)
assert run.job_id == job_id, f"run {run_id} is not a run of the job"
print(f"job {job_id}, run {run_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Collect the values

# COMMAND ----------


def utc(ms):
    """Epoch milliseconds as an ISO time in UTC, or None."""
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S") if ms else None


def result_of(obj):
    """The result of a run or task run: the result state (SUCCESS, FAILED, UPSTREAM_FAILED, ...), else the
    termination code, else the life-cycle state of a run that has not finished."""
    state, status = obj.state, obj.status
    if state and state.result_state:
        return state.result_state.value
    if status and status.termination_details and status.termination_details.code:
        return status.termination_details.code.value
    if state and state.life_cycle_state:
        return state.life_cycle_state.value
    return "UNKNOWN"


# If the run lists more than one task run for a task key (a repaired task), keep the last attempt
last = {}
for t in run.tasks or []:
    if t.task_key not in last or (t.attempt_number or 0, t.start_time or 0) >= (
            last[t.task_key].attempt_number or 0, last[t.task_key].start_time or 0):
        last[t.task_key] = t

rows = []
for t in sorted(last.values(), key=lambda t: (t.start_time or 0, t.task_key)):
    notebook = Path(t.notebook_task.notebook_path).name if t.notebook_task and t.notebook_task.notebook_path else ""
    seconds = round((t.end_time - t.start_time) / 1000, 1) if t.start_time and t.end_time else None
    rows.append({
        "task": t.task_key,
        "notebook": notebook,
        "depends_on": sorted(d.task_key for d in (t.depends_on or [])),
        "result": result_of(t),
        "start_utc": utc(t.start_time),
        "end_utc": utc(t.end_time),
        "seconds": seconds,
    })

# The most tasks that ran at the same time: a sweep over the start and end times of the last attempts
events = sorted([(t.start_time, 1) for t in last.values() if t.start_time and t.end_time]
                + [(t.end_time, -1) for t in last.values() if t.start_time and t.end_time])
running = most_at_once = 0
for _, step in events:  # at equal times an end (-1) sorts before a start (+1)
    running += step
    most_at_once = max(most_at_once, running)

repairs = sum(1 for item in (run.repair_history or []) if item.type and item.type.value == "REPAIR")

# The commit of the Git folder now (the job ran the notebooks of this folder)
# A Git folder under /Users is reported by get_status as a DIRECTORY (seen on 2026-12-02); its object_id is the
# id that repos.get takes, and repos.get returns its branch and commit
info = w.workspace.get_status(ROOT.as_posix().removeprefix("/Workspace"))
try:
    repo = w.repos.get(info.object_id)
except Exception as e:  # the folder is not a Git folder
    raise AssertionError(f"this notebook is not in a Git folder (repos.get: {type(e).__name__})") from None
assert repo.head_commit_id, "the Git folder has no commit"

starts = [t.start_time for t in last.values() if t.start_time]
ends = [t.end_time for t in last.values() if t.end_time]
report = {
    "job": JOB_NAME,
    "run_id": run_id,
    "result": result_of(run),
    "trigger": run.trigger.value if run.trigger else None,
    "start_utc": utc(run.start_time),
    "end_utc": utc(run.end_time),
    "start_to_end_seconds": round((run.end_time - run.start_time) / 1000) if run.start_time and run.end_time else None,
    "first_task_start_utc": utc(min(starts)) if starts else None,
    "last_task_end_utc": utc(max(ends)) if ends else None,
    "repairs": repairs,
    "tasks": len(rows),
    "most_tasks_at_once": most_at_once,
    "git_folder_commit_at_report_time": repo.head_commit_id,
    "git_folder_branch_at_report_time": repo.branch,
    "report_written_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
    "task_runs": rows,
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check and write

# COMMAND ----------

lines = [
    f"# Job run {run_id}: {report['result']}",
    "",
    f"- Job: `{JOB_NAME}` (databricks/jobs/nps_pipeline.job.yml), deployed from the bundle in databricks.yml",
    f"- Started by: {report['trigger']}; start {report['start_utc']} UTC, end {report['end_utc']} UTC, "
    f"{report['start_to_end_seconds']} s from start to end"
    + (" (the time before each repair included)" if repairs else ""),
    f"- Repairs: {repairs}; tasks: {len(rows)}; most tasks running at the same time (last attempt of each task): "
    f"{most_at_once}",
    f"- Git folder at report time ({report['report_written_utc']} UTC): commit {repo.head_commit_id}, "
    f"branch {repo.branch}",
    "",
    "| Task | Notebook | Waits for | Result | Start (UTC) | End (UTC) | Seconds |",
    "| --- | --- | --- | --- | --- | --- | --- |",
]
for r in rows:
    lines.append(f"| {r['task']} | {r['notebook']} | {', '.join(r['depends_on']) or '-'} | {r['result']} | "
                 f"{r['start_utc'] or '-'} | {r['end_utc'] or '-'} | "
                 f"{'-' if r['seconds'] is None else r['seconds']} |")
markdown = "\n".join(lines) + "\n"
as_json = json.dumps(report, indent=1) + "\n"

# Nothing personal may reach the files: no '@', no workspace address, not the user's short name
user = w.current_user.me().user_name or ""
short = user.split("@")[0].lower()
host = (w.config.host or "").lower().removeprefix("https://").removeprefix("http://").rstrip("/")
for name, text in [("markdown", markdown), ("json", as_json)]:
    low = text.lower()
    assert "@" not in text, f"the {name} output holds an '@'"
    assert not host or host not in low, f"the {name} output holds the workspace address"
    assert len(short) < 3 or short not in low, f"the {name} output holds the user's short name"

OUT.mkdir(parents=True, exist_ok=True)
stem = f"run_{run_id}_r{repairs}"
(OUT / f"{stem}.md").write_text(markdown, encoding="utf-8")
(OUT / f"{stem}.json").write_text(as_json, encoding="utf-8")
assert (OUT / f"{stem}.md").read_text(encoding="utf-8") == markdown
assert json.loads((OUT / f"{stem}.json").read_text(encoding="utf-8")) == report
print(markdown)
print(f"written: {stem}.md and {stem}.json in {OUT.as_posix()}/")
