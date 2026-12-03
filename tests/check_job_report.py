"""Run databricks/jobs/job_run_report.py against a stand-in Jobs API and check what it writes.

The notebook's own cells run (read with read_cells of tests/run_notebook_local.py), with a stand-in WorkspaceClient W
whose answers are real databricks-sdk dataclasses made with from_dict, as the API would return them. Each fixture
puts a user name (someone@example.com), its short name and a workspace address into the job name, the run name, the
notebook paths and the error messages, as the real API does; none of them may reach the written files.

Cases:
- success: 10 tasks, three of them (export_gold, reservations, gdelt_news) at the same time;
- failed: reservations fails a gate, the three tasks after it are Upstream failed, and the run is Failed;
- repaired: the failed run after one repair that reran reservations and the three tasks after it (counted with
  their last attempts, so reservations no longer overlaps export_gold: at most 2 tasks at once);
- leak: a task key holds the user's short name, so the notebook must stop before it writes anything;
- not a Git folder: repos.get finds no Git folder for the notebook's folder, so the notebook must stop before it
  writes anything.

As the workspace answered on 2026-12-02, get_status reports the Git folder as a DIRECTORY, and repos.get with its
object_id returns the branch and commit; the stand-in answers the same way.

From the repository root (the pinned versions of CI):
  uv run --no-project --python 3.12 --with pandas==2.2.3 --with databricks-sdk==0.67.0 python -I tests/check_job_report.py
Prints "job run report check passed" at the end; exit code 1 on a failure.
"""
import json
import os
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace

from databricks.sdk.errors import NotFound
from databricks.sdk.service import iam, jobs, workspace

ROOT = Path(__file__).resolve().parents[1]
NOTEBOOK = ROOT / "databricks" / "jobs" / "job_run_report.py"
sys.path.insert(0, str(ROOT / "tests"))
from run_notebook_local import read_cells  # noqa: E402

USER = "someone@example.com"
HOST = "https://dbc-0000.cloud.example.com"
JOB_ID, RUN_ID = 101, 9001
PATH = f"/Users/{USER}/Tourism/databricks/notebooks"
T0 = 1_764_700_000_000  # epoch milliseconds

# task key, notebook, depends on, start and end in seconds after T0
GRAPH = [
    ("setup", "00_setup", [], 0, 40),
    ("bronze", "01_bronze", ["setup"], 45, 120),
    ("silver", "02_silver", ["bronze"], 125, 200),
    ("gold", "03_gold", ["silver"], 205, 240),
    ("export_gold", "04_export_gold", ["gold"], 245, 270),
    ("reservations", "05_reservations", ["gold"], 245, 400),
    ("gdelt_news", "07_gdelt_news", ["gold"], 246, 380),
    ("star_schema", "09_star_schema", ["reservations", "gdelt_news"], 405, 640),
    ("detail_star", "10_detail_star", ["star_schema"], 645, 1040),
    ("queries", "11_queries", ["detail_star"], 1045, 1150),
]
AFTER_RESERVATIONS = {"reservations", "star_schema", "detail_star", "queries"}


def task_run(key, notebook, deps, start, end, result, attempt=0, message=""):
    """One task run as the Jobs API returns it; an Upstream failed task never started."""
    started = result != "UPSTREAM_FAILED"
    return {
        "task_key": key, "run_id": RUN_ID * 100 + len(key) + 1000 * attempt, "attempt_number": attempt,
        "notebook_task": {"notebook_path": f"{PATH}/{notebook}", "source": "WORKSPACE"},
        "depends_on": [{"task_key": d} for d in deps],
        "start_time": T0 + start * 1000 if started else 0,
        "end_time": T0 + end * 1000 if started else 0,
        "state": {"life_cycle_state": "TERMINATED", "result_state": result,
                  "state_message": message or f"{result} in {HOST}{PATH}/{notebook}"},
        "status": {"state": "TERMINATED",
                   "termination_details": {"code": "SUCCESS" if result == "SUCCESS" else "RUN_EXECUTION_ERROR",
                                           "type": "SUCCESS" if result == "SUCCESS" else "CLIENT_ERROR",
                                           "message": message}},
        "run_page_url": f"{HOST}/jobs/{JOB_ID}/runs/{RUN_ID}",
    }


def run_of(tasks, result, repairs=0, end=1150):
    history = [{"type": "ORIGINAL", "id": 1}] + [{"type": "REPAIR", "id": 2 + i} for i in range(repairs)]
    return {
        "job_id": JOB_ID, "run_id": RUN_ID, "run_name": "[dev someone] nps_tourism_pipeline",
        "creator_user_name": USER, "run_page_url": f"{HOST}/jobs/{JOB_ID}/runs/{RUN_ID}",
        "start_time": T0 - 5000, "end_time": T0 + end * 1000 + 3000, "trigger": "ONE_TIME", "run_type": "JOB_RUN",
        "state": {"life_cycle_state": "TERMINATED", "result_state": result, "state_message": f"by {USER}"},
        "tasks": tasks, "repair_history": history,
    }


GATE_ERROR = f"AssertionError: only pull_date= folders may be here, move these: [fault_test.txt] ({HOST}{PATH})"
SUCCESS = run_of([task_run(*g, "SUCCESS") for g in GRAPH], "SUCCESS")
FIRST = [task_run(*g, ("FAILED" if g[0] == "reservations" else "UPSTREAM_FAILED") if g[0] in AFTER_RESERVATIONS
                  else "SUCCESS", message=GATE_ERROR if g[0] == "reservations" else "") for g in GRAPH]
FAILED = run_of(FIRST, "FAILED", end=400)
REPAIRED = run_of(FIRST + [task_run(k, nb, deps, s + 2000, e + 2000, "SUCCESS", attempt=1)
                           for k, nb, deps, s, e in GRAPH if k in AFTER_RESERVATIONS], "SUCCESS", repairs=1, end=3150)


class StandIn:
    """The parts of WorkspaceClient that the notebook calls."""

    def __init__(self, run_dict, job_name="[dev someone] nps_tourism_pipeline", git_folder=True):
        run = jobs.Run.from_dict(run_dict)
        job = jobs.BaseJob.from_dict({"job_id": JOB_ID, "creator_user_name": USER,
                                      "settings": {"name": job_name, "tags": {"project": "nps_tourism", "dev": "someone"}}})
        other = jobs.BaseJob.from_dict({"job_id": 7, "settings": {"name": "another job", "tags": {}}})
        self.calls = []

        def list_runs(**kwargs):
            self.calls.append(("list_runs", kwargs))
            return iter([jobs.BaseRun.from_dict({k: v for k, v in run_dict.items() if k != "tasks"})])

        def get_run(run_id, **kwargs):
            self.calls.append(("get_run", run_id, kwargs))
            assert run_id == RUN_ID
            return run

        self.jobs = SimpleNamespace(list=lambda **kwargs: iter([other, job]), list_runs=list_runs, get_run=get_run)
        # As the workspace answered on 2026-12-02: get_status reports a Git folder under /Users as a DIRECTORY, and
        # repos.get(object_id) returns its branch and commit. For a plain folder repos.get raises NotFound.
        self.workspace = SimpleNamespace(get_status=lambda path: workspace.ObjectInfo.from_dict(
            {"object_type": "DIRECTORY", "object_id": 55, "path": f"/Users/{USER}/Tourism"}))

        def get_repo(repo_id):
            if not git_folder:
                raise NotFound(f"Repo {repo_id} does not exist in {HOST} for {USER}")
            return workspace.GetRepoResponse.from_dict(
                {"id": repo_id, "head_commit_id": "0123456789abcdef0123456789abcdef01234567", "branch": "main",
                 "path": f"/Users/{USER}/Tourism", "url": "https://github.com/someone/repo"})

        self.repos = SimpleNamespace(get=get_repo)
        self.current_user = SimpleNamespace(me=lambda: iam.User.from_dict({"userName": USER}))
        self.config = SimpleNamespace(host=HOST)


def run_notebook(stand_in, out):
    """Run the Python cells of the notebook in one namespace, from its folder, as Run all does."""
    namespace = {"__name__": "__main__", "W": stand_in, "OUT": str(out), "RUN_ID": ""}
    cwd = os.getcwd()
    os.chdir(NOTEBOOK.parent)
    try:
        for i, (kind, source) in enumerate(read_cells(NOTEBOOK), 1):
            if kind == "python":
                exec(compile(source, f"{NOTEBOOK.name}, cell {i}", "exec"), namespace)
            else:
                assert kind == "md", f"cell {i}: unexpected {kind} cell"
    finally:
        os.chdir(cwd)
    return namespace


def check_case(name, run_dict, expect):
    with tempfile.TemporaryDirectory() as tmp:
        stand_in = StandIn(run_dict)
        ns = run_notebook(stand_in, tmp)
        files = sorted(p.name for p in Path(tmp).iterdir())
        stem = f"run_{RUN_ID}_r{expect['repairs']}"
        assert files == [f"{stem}.json", f"{stem}.md"], f"{name}: files {files}"
        md = (Path(tmp) / f"{stem}.md").read_text(encoding="utf-8")
        report = json.loads((Path(tmp) / f"{stem}.json").read_text(encoding="utf-8"))
    for text in (md, json.dumps(report)):
        low = text.lower()
        for bad in ("@", "someone", "example", "dbc-0000", "/users/", "/workspace", "github.com", "fault_test"):
            assert bad not in low, f"{name}: the output holds {bad!r}"
    assert report["run_id"] == RUN_ID and report["job"] == "nps_tourism_pipeline", name
    assert report["result"] == expect["result"], f"{name}: result {report['result']}"
    assert report["repairs"] == expect["repairs"], f"{name}: repairs {report['repairs']}"
    assert report["tasks"] == 10 and len(report["task_runs"]) == 10, f"{name}: {report['tasks']} tasks"
    assert report["most_tasks_at_once"] == expect["most"], f"{name}: most at once {report['most_tasks_at_once']}"
    assert report["git_folder_commit_at_report_time"] == "0123456789abcdef0123456789abcdef01234567", name
    results = {r["task"]: r["result"] for r in report["task_runs"]}
    assert results == expect["results"], f"{name}: results {results}"
    by_task = {r["task"]: r for r in report["task_runs"]}
    assert by_task["star_schema"]["depends_on"] == ["gdelt_news", "reservations"], name
    assert by_task["setup"]["notebook"] == "00_setup" and by_task["setup"]["seconds"] == 40.0, name
    if expect["repairs"]:
        for key in AFTER_RESERVATIONS:  # the last attempt: the repair, 2000 s after the first attempt
            assert by_task[key]["start_utc"] > by_task["gold"]["end_utc"], f"{name}: {key} is not the last attempt"
        assert "time before each repair included" in md, f"{name}: the repair note is missing"
    if expect["result"] == "FAILED":
        assert by_task["queries"]["seconds"] is None and by_task["queries"]["start_utc"] is None, name
    assert ("list_runs" in [c[0] for c in stand_in.calls]), f"{name}: the newest finished run was not looked up"
    assert any(c[0] == "get_run" and c[2].get("include_history") for c in stand_in.calls), name
    assert f"| reservations | 05_reservations | gold | {results['reservations']} |" in md, f"{name}: markdown row"
    print(f"{name}: {report['result']}, {report['tasks']} tasks, {report['repairs']} repairs, "
          f"most at once {report['most_tasks_at_once']}: ok")


def main() -> int:
    success = {k: "SUCCESS" for k, *_ in GRAPH}
    check_case("success", SUCCESS, {"result": "SUCCESS", "repairs": 0, "most": 3, "results": success})
    failed = {k: ("FAILED" if k == "reservations" else "UPSTREAM_FAILED") if k in AFTER_RESERVATIONS else "SUCCESS"
              for k, *_ in GRAPH}
    check_case("failed", FAILED, {"result": "FAILED", "repairs": 0, "most": 3, "results": failed})
    check_case("repaired", REPAIRED, {"result": "SUCCESS", "repairs": 1, "most": 2, "results": success})

    # A task key with the user's short name: the check before writing must stop the notebook
    leaky = json.loads(json.dumps(SUCCESS))
    leaky["tasks"][0]["task_key"] = "setup_someone"
    with tempfile.TemporaryDirectory() as tmp:
        try:
            run_notebook(StandIn(leaky), tmp)
        except AssertionError as e:
            assert "short name" in str(e), f"leak: stopped for another reason: {e}"
            assert not any(Path(tmp).iterdir()), "leak: a file was written before the check"
            print("leak: stopped before writing: ok")
        else:
            raise AssertionError("leak: the short name in a task key was not caught")

    # A plain folder, not a Git folder: no commit to record, so the notebook must stop before it writes anything,
    # with a message that names no path, user or host
    with tempfile.TemporaryDirectory() as tmp:
        try:
            run_notebook(StandIn(SUCCESS, git_folder=False), tmp)
        except AssertionError as e:
            assert "not in a Git folder" in str(e), f"not a Git folder: stopped for another reason: {e}"
            assert not any(bad in str(e).lower() for bad in ("@", "someone", "dbc-0000")), f"message leaks: {e}"
            assert not any(Path(tmp).iterdir()), "not a Git folder: a file was written"
            print("not a Git folder: stopped before writing: ok")
        else:
            raise AssertionError("not a Git folder: the notebook did not stop")
    print("job run report check passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
