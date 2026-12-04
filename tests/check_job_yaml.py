"""Offline check of the Databricks Job as code: databricks.yml and the job files it includes.

It checks what the Deploy dialog cannot know, from the files alone (PyYAML, no workspace):
- privacy: no '@', '/Workspace' or '/Users/' in the files, and no workspace host or deployment path set in them;
- the bundle: one target, dev, in development mode, without a name prefix (development mode refuses a prefix
  without the user name);
- the job: one job, nps_tourism_pipeline, with max_concurrent_runs 1, queueing on, a run timeout, the project tag, a
  failure email to the deploying user, and no schedule, trigger, Git source or compute settings (serverless);
- every task: a unique key, a notebook path (relative to its YAML file) that is a notebook of databricks/notebooks,
  a timeout, max_retries 0, disable_auto_optimization true, run_if absent or ALL_SUCCESS, no compute keys;
- the graph: every dependency exists, no cycle, one first task, and each pair of REQUIRED_BEFORE (a notebook reads
  what the other writes) is an ancestor relation; every notebook is in the job or in EXCLUDED; the most tasks that
  can run at the same time (the largest set of tasks of which none depends on another) is at most 5, the
  Free Edition limit of concurrent job tasks per account.
Then it plants faults in copies of the parsed files (a cycle, an '@', a missing edge, a retry, a notebook path that
does not exist, a schedule, a name prefix) and checks that each one is caught.

From the repository root:
  uv run --no-project --python 3.12 --with pyyaml==6.0.2 python -I tests/check_job_yaml.py
Prints "job definition OK" at the end; exit code 1 on a failure.
"""
import copy
import glob
import itertools
import re
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
BUNDLE = ROOT / "databricks.yml"
NOTEBOOKS = ROOT / "databricks" / "notebooks"
JOB_KEY = "nps_tourism_pipeline"
EXCLUDED = {"06_forecast_test.py": "pre-registered test, run once by hand",
            "08_news_test.py": "pre-registered test, run once by hand",
            "12_dashboard_check.py": "dashboard dataset check, run by hand after 11_queries"}
# (earlier, later): the later task reads a table or file that the earlier one writes
REQUIRED_BEFORE = [
    ("setup", "bronze"),            # 01 reads the landing Volume that 00 fills
    ("bronze", "silver"),           # bronze_* -> silver_*
    ("silver", "gold"),             # silver_park_month -> gold_park_month
    ("setup", "export_gold"),       # the exports Volume
    ("gold", "export_gold"),        # gold_park_month
    ("setup", "reservations"),      # the exports Volume
    ("gold", "reservations"),       # gold_park_month keys
    ("setup", "gdelt_news"),        # the GDELT exports in the landing Volume, the exports Volume
    ("gold", "gdelt_news"),         # gold_park_month keys
    ("gold", "star_schema"),        # gold_park_month
    ("reservations", "star_schema"),  # gold_park_month_reservations
    ("gdelt_news", "star_schema"),  # gold_month_gkg, gold_park_month_news
    ("star_schema", "detail_star"),  # dim_park, dim_month and the monthly facts; 09 drops 10's foreign keys
    ("silver", "detail_star"),      # silver_holidays
    ("reservations", "detail_star"),  # silver_reservations
    ("gdelt_news", "detail_star"),  # silver_gdelt_matches, silver_gdelt_files
    ("star_schema", "queries"),     # the tables of 09
    ("detail_star", "queries"),     # the tables of 10
]
COMPUTE_KEYS = {"new_cluster", "existing_cluster_id", "job_cluster_key", "environment_key", "compute"}
JOB_FORBIDDEN = {"schedule", "trigger", "triggers", "continuous", "git_source", "job_clusters", "environments",
                 "performance_target", "run_as"}
FREE_EDITION_CONCURRENT_TASKS = 5
SUBSTITUTION = re.compile(r"\$\{[^}]*\}")


def load():
    """(path, raw text, parsed YAML) of databricks.yml and of every file its include globs match."""
    files = [BUNDLE]
    bundle = yaml.safe_load(BUNDLE.read_text(encoding="utf-8"))
    for pattern in bundle.get("include") or []:
        matched = sorted(Path(p) for p in glob.glob(str(ROOT / pattern)))
        assert matched, f"include {pattern!r} matches no file"
        files += matched
    return [(p, p.read_text(encoding="utf-8"), yaml.safe_load(p.read_text(encoding="utf-8"))) for p in files]


def strings(node):
    """Every string value in a parsed YAML tree."""
    if isinstance(node, dict):
        for k, v in node.items():
            yield str(k)
            yield from strings(v)
    elif isinstance(node, list):
        for v in node:
            yield from strings(v)
    elif isinstance(node, str):
        yield node


def most_at_once(tasks, ancestors):
    """The largest set of tasks of which none is an ancestor of another (brute force; a job has few tasks)."""
    keys = list(tasks)
    for size in range(len(keys), 0, -1):
        for group in itertools.combinations(keys, size):
            if all(a not in ancestors[b] and b not in ancestors[a] for a, b in itertools.combinations(group, 2)):
                return size, sorted(group)
    return 0, []


def problems_of(files):
    """Every problem found, as text; an empty list when the definition is OK. Also returns facts to print."""
    problems, facts = [], {}
    for path, raw, parsed in files:
        name = path.relative_to(ROOT).as_posix()
        for token in ("@", "/Workspace", "/Users/"):
            if token in SUBSTITUTION.sub("", raw):
                problems.append(f"{name}: holds {token!r}")
        for s in strings(parsed):
            if "@" in SUBSTITUTION.sub("", s):
                problems.append(f"{name}: a value holds '@': {s[:60]!r}")
    bundle = files[0][2]
    if (bundle.get("bundle") or {}).get("name") != "nps_tourism":
        problems.append("databricks.yml: bundle.name is not nps_tourism")
    if bundle.get("workspace"):
        problems.append("databricks.yml: a top-level workspace block (host, paths) is set")
    targets = bundle.get("targets") or {}
    if list(targets) != ["dev"]:
        problems.append(f"databricks.yml: targets are {list(targets)}, expected only dev")
    dev = targets.get("dev") or {}
    if dev.get("mode") != "development" or dev.get("default") is not True:
        problems.append("databricks.yml: dev is not mode development and default true")
    if (dev.get("presets") or {}).get("name_prefix"):
        problems.append("databricks.yml: presets.name_prefix is set (development mode needs the user name in it)")
    for key in ("workspace", "run_as", "resources", "sync"):
        if dev.get(key):
            problems.append(f"databricks.yml: target dev sets {key}")

    jobs = {}
    for path, _, parsed in files[1:]:
        for key, job in (((parsed or {}).get("resources") or {}).get("jobs") or {}).items():
            jobs[key] = (path, job)
    if list(jobs) != [JOB_KEY]:
        problems.append(f"jobs are {list(jobs)}, expected only {JOB_KEY}")
        return problems, facts
    path, job = jobs[JOB_KEY]
    name = path.relative_to(ROOT).as_posix()
    if job.get("name") != JOB_KEY:
        problems.append(f"{name}: the job name is not {JOB_KEY}")
    if job.get("max_concurrent_runs") != 1:
        problems.append(f"{name}: max_concurrent_runs is not 1")
    if (job.get("queue") or {}).get("enabled") is not True:
        problems.append(f"{name}: queueing is not enabled")
    if not isinstance(job.get("timeout_seconds"), int) or job["timeout_seconds"] <= 0:
        problems.append(f"{name}: no positive job timeout_seconds")
    if (job.get("tags") or {}).get("project") != "nps_tourism":
        problems.append(f"{name}: the tag project=nps_tourism is missing (job_run_report finds the job by it)")
    if (job.get("email_notifications") or {}).get("on_failure") != ["${workspace.current_user.userName}"]:
        problems.append(f"{name}: on_failure is not the deploying user")
    for key in sorted(JOB_FORBIDDEN & set(job)):
        problems.append(f"{name}: the job sets {key}")

    tasks = {}
    for t in job.get("tasks") or []:
        key = t.get("task_key")
        if key in tasks:
            problems.append(f"{name}: task_key {key} appears twice")
        tasks[key] = t
        nb = (t.get("notebook_task") or {}).get("notebook_path")
        target = (path.parent / nb).resolve() if nb else None
        if not target or not target.is_file() or target.parent != NOTEBOOKS.resolve():
            problems.append(f"{name}: task {key}: notebook_path {nb!r} is not a file of databricks/notebooks")
        else:
            first = target.read_text(encoding="utf-8").splitlines()[0]
            if first not in ("# Databricks notebook source", "-- Databricks notebook source"):
                problems.append(f"{name}: task {key}: {target.name} is not a Databricks notebook")
            t["_notebook"] = target.name
        if (t.get("notebook_task") or {}).get("warehouse_id") or (t.get("notebook_task") or {}).get("source"):
            problems.append(f"{name}: task {key}: sets warehouse_id or source")
        if t.get("run_if", "ALL_SUCCESS") != "ALL_SUCCESS":
            problems.append(f"{name}: task {key}: run_if is {t['run_if']}")
        if t.get("max_retries", 0) != 0:
            problems.append(f"{name}: task {key}: max_retries is not 0")
        if t.get("disable_auto_optimization") is not True:
            problems.append(f"{name}: task {key}: disable_auto_optimization is not true")
        if not isinstance(t.get("timeout_seconds"), int) or t["timeout_seconds"] <= 0:
            problems.append(f"{name}: task {key}: no positive timeout_seconds")
        for k in sorted(COMPUTE_KEYS & set(t)):
            problems.append(f"{name}: task {key}: sets {k}")

    deps = {k: [d.get("task_key") for d in (t.get("depends_on") or [])] for k, t in tasks.items()}
    for k, ds in deps.items():
        for d in ds:
            if d not in tasks:
                problems.append(f"{name}: task {k} depends on {d!r}, which is not a task")
    deps = {k: [d for d in ds if d in tasks] for k, ds in deps.items()}
    roots = [k for k, ds in deps.items() if not ds]
    if len(roots) != 1:
        problems.append(f"{name}: {len(roots)} first tasks {roots}, expected 1")

    ancestors, visiting = {}, set()

    def ancestors_of(k):
        if k in ancestors:
            return ancestors[k]
        if k in visiting:
            raise ValueError(k)
        visiting.add(k)
        found = set()
        for d in deps[k]:
            found |= {d} | ancestors_of(d)
        visiting.discard(k)
        ancestors[k] = found
        return found

    try:
        for k in tasks:
            ancestors_of(k)
    except ValueError as e:
        problems.append(f"{name}: the task graph has a cycle through {e}")
        return problems, facts
    for earlier, later in REQUIRED_BEFORE:
        if earlier not in tasks or later not in tasks:
            problems.append(f"{name}: task {earlier if earlier not in tasks else later} is missing")
        elif earlier not in ancestors[later]:
            problems.append(f"{name}: {later} does not wait for {earlier}")
    used = {t.get("_notebook") for t in tasks.values()}
    for nb in sorted(p.name for p in NOTEBOOKS.iterdir() if p.suffix in (".py", ".sql")):
        if nb not in used and nb not in EXCLUDED:
            problems.append(f"{name}: notebook {nb} is neither in the job nor in EXCLUDED")
    width, group = most_at_once(tasks, ancestors)
    if width > FREE_EDITION_CONCURRENT_TASKS:
        problems.append(f"{name}: {width} tasks can run at once, more than {FREE_EDITION_CONCURRENT_TASKS}")
    facts.update(tasks=len(tasks), width=width, group=group, root=roots,
                 order=[t.get("_notebook") for t in tasks.values()])
    return problems, facts


def planted(files, fault):
    """A deep copy of the parsed files with one fault, for the self-test."""
    files = copy.deepcopy(files)
    path, raw, job_file = files[1]
    tasks = job_file["resources"]["jobs"][JOB_KEY]["tasks"]
    by_key = {t["task_key"]: t for t in tasks}
    if fault == "cycle":
        by_key["setup"]["depends_on"] = [{"task_key": "queries"}]
    elif fault == "at sign":
        job_file["resources"]["jobs"][JOB_KEY]["email_notifications"]["on_failure"] = ["someone@example.com"]
    elif fault == "missing edge":
        by_key["star_schema"]["depends_on"] = [{"task_key": "reservations"}]
    elif fault == "retry":
        by_key["silver"]["max_retries"] = 2
    elif fault == "bad path":
        by_key["queries"]["notebook_task"]["notebook_path"] = "../notebooks/11_query.py"
    elif fault == "schedule":
        job_file["resources"]["jobs"][JOB_KEY]["schedule"] = {"quartz_cron_expression": "0 0 6 1 * ?",
                                                              "timezone_id": "UTC"}
    elif fault == "name prefix":
        files[0][2]["targets"]["dev"]["presets"] = {"name_prefix": "[dev] "}
    return files


def main() -> int:
    files = load()
    for path, _, _ in files:
        print("read", path.relative_to(ROOT).as_posix())
    problems, facts = problems_of(files)
    if problems:
        print("PROBLEMS:")
        for p in problems:
            print(" -", p)
        return 1
    print(f"{facts['tasks']} tasks, first task {facts['root'][0]}; notebooks: {', '.join(facts['order'])}")
    print(f"most tasks that can run at once: {facts['width']} ({', '.join(facts['group'])}); "
          f"the Free Edition limit is {FREE_EDITION_CONCURRENT_TASKS}")
    print(f"excluded: {', '.join(f'{k} ({v})' for k, v in EXCLUDED.items())}")
    for fault in ["cycle", "at sign", "missing edge", "retry", "bad path", "schedule", "name prefix"]:
        found, _ = problems_of(planted(files, fault))
        assert found, f"self-test: the planted fault {fault!r} was not caught"
        print(f"self-test: planted {fault!r} caught: {found[0]}")
    print("job definition OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
