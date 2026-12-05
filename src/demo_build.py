"""Build the no-login demo page, docs/index.html, from files committed in the repository.

The page is static: GitHub Pages serves it from the docs folder, and a viewer needs no Databricks account. It shows
the results: the held-out forecast test per park; for a park picked on a map, its monthly visits, the order hours of
its timed camping reservations and its in-sample correlations; and how the lakehouse was built, as a pipeline
diagram, the timeline of the Databricks Job run and the row counts of the 13 star tables. It reads only committed
files, all of them aggregates:
- docs/star_runs/dashboard/*.csv: the datasets of the AI/BI dashboard, as 12_dashboard_check ran them on Databricks;
- docs/job_runs/*.json: the run report of the Databricks Job (task names, start and end times, results);
- src/ingest/parks.py: the park names and coordinates;
- README.md: the numbers of the pipeline diagram that are not in the datasets (RIDB rows, scan hours, dashboard pages);
- src/dashboard_build.py: the answer sentence and the notes of the dashboard, so that the page and the dashboard say
  the same thing.
Before writing, it checks that the data are complete, that they give the answer's 3 of 5 and 2 of 5 over 21 held-out
months, that every Job task succeeded, and that the README still states the facts in README_FACTS.
The charts are drawn in the browser with Plotly.js and the map with Leaflet, both pinned and loaded from a CDN with
subresource integrity. The map tiles come from OpenStreetMap.

From the repository root:
  uv run --no-project --python 3.12 python -I src/demo_build.py          writes docs/index.html and docs/.nojekyll
  uv run --no-project --python 3.12 python -I src/demo_build.py --check  exit code 1 unless both files match
Standard library only.
"""
import argparse
import csv
import html
import json
import re
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))  # python -I leaves the script's folder off sys.path

import dashboard_build as db  # noqa: E402
from ingest.parks import PARKS  # noqa: E402

DATASETS = ROOT / "docs" / "star_runs" / "dashboard"
OUT = ROOT / "docs" / "index.html"
NOJEKYLL = ROOT / "docs" / ".nojekyll"  # serve docs/ as it is, without a Jekyll build
REPO_URL = "https://github.com/vacucity/Tourism"
PAGES_URL = "https://vacucity.github.io/Tourism/"
RUN_REPORT = "docs/job_runs/run_142632243777053_r0.md"
RUN_JSON = ROOT / "docs" / "job_runs" / "run_142632243777053_r0.json"
PARK_ORDER = ["GRCA", "GRSM", "YELL", "YOSE", "ZION"]
DEFAULT_PARK = "YOSE"

PLOTLY = ("https://cdn.jsdelivr.net/npm/plotly.js-basic-dist-min@2.35.2/plotly-basic.min.js",
          "sha384-wQ3lfCxuvLfhHGiSdHF5+e3NZ1zNwEMd8/nII+K7VKChF9llO/OwOcn/aVRkB7az")
LEAFLET_JS = ("https://cdn.jsdelivr.net/npm/leaflet@1.9.4/dist/leaflet.js",
              "sha384-cxOPjt7s7Iz04uaHJceBmS+qpjv2JkIHNVcuOrM+YHwZOmJGBXI00mdUXEq65HTH")
LEAFLET_CSS = ("https://cdn.jsdelivr.net/npm/leaflet@1.9.4/dist/leaflet.css",
               "sha384-sHL9NAb7lN7rfvG5lfHpm643Xkcjzp4jFvuavGOndn6pjVqS6ny56CAt3nsEVT4H")
EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")

# Facts the captions and the pipeline diagram rely on, as the README states them (check_data looks for each one)
README_FACTS = ["only ZION's effect is more than twice its standard error", "P = 0.5022",
                "MySQL 3NF<br/>OLTP system of record", "forecast tests, 06 and 08, ran once on "
                "the Gold tables", "eight analytic queries"]
# Edges of the README's architecture diagram that the pipeline diagram draws, each checked as its own line
README_EDGES = ["GD --> ST", "S --> ST", "GD --> T", "ST --> Q", "ST --> D", "T --> D"]
# Numbers of the pipeline diagram that only the README states: pattern, and the group that holds the number
README_NUMBERS = {"ridb_rows": r"11 yearly files, ([\d,]+) rows", "scan_hours": r"The first pass took ([\d.]+) hours",
                  "dashboard_pages": r"an AI/BI dashboard of (\d+) pages"}


# ---------------------------------------------------------------- inputs

def rows(name: str) -> list[dict]:
    with open(DATASETS / f"{name}.csv", newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def num(text: str):
    """A CSV number as int or float; an empty cell as None."""
    if text == "":
        return None
    value = float(text)
    return int(value) if value.is_integer() and "." not in text else value


def small_r() -> dict:
    """The |r| that cannot be told from 0, by number of months, from the dashboard's note."""
    m = re.fullmatch(r"For (\d+) independent months, \|r\| below about ([\d.]+) cannot be told from 0 "
                     r"\(about ([\d.]+) for (\d+)\)\.", db.SMALL_R)
    assert m, db.SMALL_R
    return {m.group(1): float(m.group(2)), m.group(4): float(m.group(3))}


def page_data() -> dict:
    """Everything the charts draw, from the committed dataset CSVs and parks.py."""
    heft = {k: num(v) for k, v in rows("heft")[0].items()}
    forecast = [{"park": r["park_code"], "signal": r["signal"], "b": num(r["mape_b"]), "r": num(r["mape_r"]),
                 "saved": num(r["mape_reduction"]), "months": num(r["held_out_months"]),
                 "lowered": num(r["res_lowered"] if r["signal"] == "bookings" else r["news_lowered"])}
                for r in rows("forecast_tests")]
    visits = {p: [] for p in PARK_ORDER}
    for r in rows("park_month"):
        visits[r["park_code"]].append([r["month_start"][:7], num(r["visitors"])])
    hours = {p: [None] * 24 for p in PARK_ORDER}
    for r in rows("hour_of_day_pt"):
        hours[r["park_code"]][int(r["hour_pt"])] = [num(r["pct_of_park"]), num(r["reservations"])]
    rush = {r["park_code"]: {"timed": num(r["timed_camping_reservations"]), "hour": num(r["busiest_hour_pt"]),
                             "hour_pct": num(r["busiest_hour_pct"]), "cell_day": num(r["busiest_cell_day_of_month"]),
                             "cell_hour": num(r["busiest_cell_hour_pt"]), "cell_pct": num(r["busiest_cell_pct"]),
                             "median_busiest": num(r["median_lead_days_busiest_hour"]),
                             "median_other": num(r["median_lead_days_other_hours"])}
            for r in rows("q03_release_rush")}
    lead = {p: [] for p in PARK_ORDER}
    for r in rows("q02_otb_lead_times"):
        lead[r["park_code"]].append([num(r["days_before_day1"]), num(r["corr_vs_usual_month"])])
    signals = {r["park_code"]: {"months": num(r["months"]), "corr_bookings_day1": num(r["corr_bookings_day1"])}
               for r in rows("q07_signal_comparison")}
    tables = [{"star": r["star"], "table": r["table_name"], "grain": r["grain"].replace(" x ", " × "),
               "rows": num(r["row_count"])} for r in rows("star_tables")]
    parks = [{"code": p, "name": PARKS[p]["name"], "short": PARKS[p]["name"].replace(" National Park", ""),
              "lat": PARKS[p]["latitude"], "lon": PARKS[p]["longitude"]} for p in PARK_ORDER]
    return {"parks": parks, "default_park": DEFAULT_PARK, "heft": heft, "forecast": forecast, "visits": visits,
            "hours": hours, "rush": rush, "lead": lead, "signals": signals, "tables": tables, "small_r": small_r(),
            "job": job_run(), "notes": {"YELL": db.FLOOD.replace("YELL's", "Yellowstone's")}}


def job_run() -> dict:
    """The Job run: per task its notebook, seconds from the first task's start, duration and whether it overlapped
    another task. Only these fields: the run report also names the Git folder commit, which the page does not need."""
    with open(RUN_JSON, encoding="utf-8") as f:
        run = json.load(f)
    t0 = datetime.fromisoformat(run["first_task_start_utc"])
    notebook = {t["task"]: t["notebook"] for t in run["task_runs"]}
    tasks = []
    for t in run["task_runs"]:
        start = (datetime.fromisoformat(t["start_utc"]) - t0).total_seconds()
        end = (datetime.fromisoformat(t["end_utc"]) - t0).total_seconds()
        tasks.append({"notebook": t["notebook"], "depends_on": [notebook[x] for x in t["depends_on"]],
                      "result": t["result"],
                      "start": start, "end": end, "seconds": t["seconds"],
                      "start_utc": t["start_utc"][11:], "end_utc": t["end_utc"][11:]})
    tasks.sort(key=lambda t: (t["start"], t["notebook"]))
    for t in tasks:
        t["parallel"] = any(u is not t and u["start"] < t["end"] and t["start"] < u["end"] for u in tasks)
    return {"date": run["start_utc"][:10], "result": run["result"], "seconds": run["start_to_end_seconds"],
            "at_once": run["most_tasks_at_once"], "repairs": run["repairs"], "tasks": tasks,
            "task_count": run["tasks"]}


def check_data(data: dict, md: str) -> None:
    """The data must be complete and agree with the answer and the captions."""
    for p in PARK_ORDER:
        assert len(data["visits"][p]) == 132, (p, "visits")
        assert all(h is not None for h in data["hours"][p]), (p, "hours")
        assert [x[0] for x in data["lead"][p]] == [0, 30, 60, 90, 120, 150], (p, "lead")
        assert p in data["rush"] and p in data["signals"], p
        assert str(data["signals"][p]["months"]) in data["small_r"], (p, data["signals"][p])
    for signal, parks in (("bookings", 3), ("news", 2)):
        got = [f for f in data["forecast"] if f["signal"] == signal]
        assert len(got) == 5 and sum(f["lowered"] for f in got) == parks, (signal, got)
        assert all(f["lowered"] == (round(f["b"], 2) > round(f["r"], 2)) for f in got), signal
        assert all(f["months"] == 21 for f in got), signal
    answer = db.TITLE_LINES[-1]
    assert "Held out over 21 months (2024-01 to 2025-09)" in answer, answer
    assert "in 3 of 5 parks" in answer and "in 2 of 5" in answer, answer
    assert [t["star"] for t in data["tables"]].count("monthly") == 6 and len(data["tables"]) == 13
    job = data["job"]
    assert job["result"] == "SUCCESS" and job["repairs"] == 0 and len(job["tasks"]) == job["task_count"] == 10, job
    assert all(t["result"] == "SUCCESS" for t in job["tasks"]), job["tasks"]
    assert max(sum(u["start"] <= t["start"] < u["end"] for u in job["tasks"]) for t in job["tasks"]) == job["at_once"]
    for fact in README_FACTS:
        assert fact in md, fact
    for e in README_EDGES:
        assert re.search(rf"^\s*{re.escape(e)}(\[|\s*$)", md, re.M), e
    for key, pattern in README_NUMBERS.items():
        assert len(re.findall(pattern, md)) == 1, key


# ---------------------------------------------------------------- the pipeline diagram

def esc(text: str) -> str:
    return html.escape(text, quote=False)


def node(x, y, w, h, kind, title, sub=""):
    """A box with a bold title and, below it, a smaller line; kind is its CSS class."""
    inv = " inv" if kind == "n-star" else ""
    cx, cy = x + w / 2, y + h / 2
    out = f'<rect class="{kind}" x="{x}" y="{y}" width="{w}" height="{h}" rx="9"/>'
    if sub:
        return (out + f'<text class="t{inv}" x="{cx:g}" y="{cy - 3:g}" text-anchor="middle">{esc(title)}</text>'
                f'<text class="s{inv}" x="{cx:g}" y="{cy + 13:g}" text-anchor="middle">{esc(sub)}</text>')
    return out + f'<text class="t" x="{cx:g}" y="{cy + 4.5:g}" text-anchor="middle">{esc(title)}</text>'


def edge(points, marker, arrow=True):
    d = "M" + " L".join(f"{x:g} {y:g}" for x, y in points)
    return f'<path class="e" d="{d}"' + (f' marker-end="url(#{marker})"' if arrow else "") + "/>"


def label(x, y, text, anchor="start"):
    return f'<text class="l" x="{x:g}" y="{y:g}" text-anchor="{anchor}">{esc(text)}</text>'


def band(x, y, w, h, kind, text, tx, ty, anchor="start"):
    return (f'<rect class="{kind}" x="{x}" y="{y}" width="{w}" height="{h}" rx="14"/>'
            f'<text class="bl" x="{tx}" y="{ty}" text-anchor="{anchor}">{esc(text)}</text>')


def group(x, y, w, h, title):
    return (f'<rect class="n-box" x="{x}" y="{y}" width="{w}" height="{h}" rx="12"/>'
            f'<text class="bt" x="{x + w / 2:g}" y="{y + 19:g}" text-anchor="middle">{esc(title)}</text>')


def svg(cls, marker, width, height, body):
    return (f'<svg class="pipe-svg {cls}" viewBox="0 0 {width} {height}" aria-hidden="true" focusable="false">'
            f'<defs><marker id="{marker}" viewBox="0 0 8 8" refX="7.5" refY="4" markerWidth="7" markerHeight="7" '
            f'orient="auto-start-reverse"><path d="M0 0.5 L8 4 L0 7.5 z" fill="#8a8a8a"/></marker></defs>'
            + "".join(body) + "</svg>")


def pipeline(data: dict, md: str) -> str:
    """The pipeline as two SVG drawings, wide and narrow (the stylesheet shows one), and its text for screen readers.
    The edges follow the README's architecture diagram: Gold feeds the monthly star and the forecast tests, Silver
    the detail star, the stars feed the queries and the dashboard, and the tests feed the dashboard. The edge from the
    monthly star to the detail star is in docs/pipeline.md (Architecture as built): 10_detail_star reads dim_park and
    checks its totals against the facts of 09."""
    h = data["heft"]
    got = {k: re.search(p, md).group(1) for k, p in README_NUMBERS.items()}
    rows = f"{int(got['ridb_rows'].replace(',', '')) / 1e6:.1f}M"
    files, records = f"{h['gkg_files']:,}", f"{h['gkg_records'] / 1e6:.1f}M"
    tb, hours, pages = f"{h['tb_decompressed']:.2f}", got["scan_hours"], got["dashboard_pages"]
    n = {s: sum(t["star"] == s for t in data["tables"]) for s in ("monthly", "detail")}
    stars = f"2 stars · {n['monthly'] + n['detail']} tables"
    m = "arrow-wide"
    wide = [
        band(0, 0, 1024, 116, "b-laptop", "ON A LAPTOP", 16, 25),
        band(0, 164, 1024, 260, "b-cloud", "DATABRICKS", 16, 189),
        node(16, 40, 196, 56, "n-src", "Recreation.gov files", f"{rows} rows, FY2015–FY2025"),
        node(240, 40, 176, 56, "n-src", "MySQL, 3NF", "OLTP system of record"),
        node(448, 40, 172, 56, "n-src", "GDELT news archive", f"{files} files listed"),
        node(648, 40, 172, 56, "n-src", f"Full scan, {hours} h", f"{tb} TB, {records} records"),
        node(852, 40, 156, 56, "n-src", "NPS · NOAA · OPM", "and Google Trends"),
        edge([(212, 68), (240, 68)], m), edge([(620, 68), (648, 68)], m),
        edge([(328, 96), (328, 142)], m, False), edge([(734, 96), (734, 142)], m, False),
        edge([(930, 96), (930, 142), (136, 142), (136, 262)], m),
        '<circle class="j" cx="328" cy="142" r="2.5"/><circle class="j" cx="734" cy="142" r="2.5"/>',
        label(336, 134, "watermarked extract"), label(742, 134, "matches and counts"), label(938, 134, "files"),
        node(16, 262, 140, 56, "n-land", "Landing Volume", "Unity Catalog"),
        node(188, 262, 134, 56, "n-bronze", "Bronze", "as landed"),
        node(350, 262, 134, 56, "n-silver", "Silver", "typed, deduplicated"),
        node(512, 262, 134, 56, "n-gold", "Gold", "park × month"),
        edge([(156, 290), (188, 290)], m), edge([(322, 290), (350, 290)], m), edge([(484, 290), (512, 290)], m),
        group(680, 236, 170, 176, stars),
        node(694, 264, 142, 52, "n-star", "Monthly star", f"{n['monthly']} tables"),
        node(694, 344, 142, 52, "n-star", "Detail star", f"{n['detail']} tables"),
        edge([(646, 290), (694, 290)], m), edge([(765, 316), (765, 344)], m),
        edge([(417, 318), (417, 370), (694, 370)], m), label(579, 362, "from Silver", "middle"),
        node(872, 180, 136, 48, "n-out", "Forecast tests", "notebooks 06, 08"),
        node(872, 266, 136, 48, "n-out", "8 SQL queries", "Spark SQL"),
        node(872, 346, 136, 48, "n-out", "AI/BI dashboard", f"{pages} pages"),
        edge([(579, 262), (579, 204), (872, 204)], m),
        edge([(850, 290), (872, 290)], m), edge([(850, 370), (872, 370)], m),
        edge([(1008, 204), (1016, 204), (1016, 370), (1008, 370)], m),
    ]
    m = "arrow-narrow"
    narrow = [
        band(0, 0, 340, 232, "b-laptop", "ON A LAPTOP", 16, 25),
        node(16, 40, 148, 52, "n-src", "Recreation.gov", f"{rows} rows"),
        node(192, 40, 132, 52, "n-src", "MySQL, 3NF", "system of record"),
        edge([(164, 66), (192, 66)], m),
        node(16, 108, 148, 52, "n-src", "GDELT archive", f"{files} files listed"),
        node(192, 108, 132, 52, "n-src", "Full scan", f"{tb} TB, {hours} h"),
        edge([(164, 134), (192, 134)], m),
        node(16, 176, 308, 40, "n-src", "NPS · NOAA · OPM · Google Trends"),
        band(0, 248, 340, 472, "b-cloud", "DATABRICKS", 324, 273, "end"),
        edge([(90, 232), (90, 284)], m), label(98, 262, "extract, matches, files"),
        node(16, 284, 148, 48, "n-land", "Landing Volume", "Unity Catalog"),
        node(16, 356, 148, 48, "n-bronze", "Bronze", "as landed"),
        node(16, 428, 148, 48, "n-silver", "Silver", "typed, deduplicated"),
        node(16, 500, 148, 48, "n-gold", "Gold", "park × month"),
        edge([(90, 332), (90, 356)], m), edge([(90, 404), (90, 428)], m), edge([(90, 476), (90, 500)], m),
        group(184, 392, 148, 168, stars),
        node(192, 428, 132, 48, "n-star", "Detail star", f"{n['detail']} tables"),
        node(192, 500, 132, 48, "n-star", "Monthly star", f"{n['monthly']} tables"),
        edge([(164, 452), (192, 452)], m), edge([(164, 524), (192, 524)], m), edge([(258, 500), (258, 476)], m),
        node(16, 580, 148, 48, "n-out", "Forecast tests", "notebooks 06 and 08"),
        edge([(90, 548), (90, 580)], m),
        node(16, 652, 148, 52, "n-out", "AI/BI dashboard", f"{pages} pages"),
        node(176, 652, 148, 52, "n-out", "8 SQL queries", "Spark SQL"),
        edge([(90, 628), (90, 652)], m), edge([(258, 560), (258, 652)], m),
        edge([(258, 640), (140, 640), (140, 652)], m), '<circle class="j" cx="258" cy="640" r="2.5"/>',
    ]
    steps = [f"On a laptop: the Recreation.gov files, {rows} rows from FY2015–FY2025, are replayed into MySQL in third "
             f"normal form, the OLTP system of record; the GDELT news archive, {files} files listed from 2015 to "
             f"2026, is scanned in full in {hours} hours, and the {h['gkg_files_ok']:,} files that passed their checks "
             f"hold {tb} TB and {records} records; the NPS, NOAA, OPM and Google Trends feeds are downloaded.",
             "A watermarked extract of MySQL, the news matches and counts, and the feed files enter one landing "
             "Volume in Unity Catalog on Databricks.",
             "Bronze keeps each source as it landed, Silver types and deduplicates it, and Gold builds park × month "
             "tables.",
             f"Gold feeds the monthly star ({n['monthly']} tables) and the forecast tests, notebooks 06 and 08; "
             f"Silver and the monthly star feed the detail star ({n['detail']} tables).",
             f"The two stars feed 8 SQL queries and the AI/BI dashboard of {pages} pages; the tests feed the "
             "dashboard."]
    return (svg("wide", "arrow-wide", 1024, 424, wide) + "\n" + svg("narrow", "arrow-narrow", 340, 720, narrow) +
            '\n<ol class="sr-only">' + "".join(f"<li>{esc(s)}</li>" for s in steps) + "</ol>")


# ---------------------------------------------------------------- text

def nowrap_months(text: str) -> str:
    """Each YYYY-MM, and 'N park-months', in a span that the browser does not break at the hyphen."""
    return re.sub(r"\b(\d{4}-\d{2}|\d+ park-months)\b", r'<span class="nw">\1</span>', text)


def minutes(seconds: float) -> str:
    return f"{int(seconds) // 60} min {round(seconds) % 60:02d} s"


def texts(data: dict, md: str) -> dict:
    months = data["visits"][PARK_ORDER[0]]
    shorts = " · ".join(p["short"] for p in data["parks"])
    held = re.search(r"Held out over (\d+) months \((\d{4}-\d{2}) to (\d{4}-\d{2})\)", db.TITLE_LINES[-1])
    lowered = {s: sum(f["lowered"] for f in data["forecast"] if f["signal"] == s) for s in ("bookings", "news")}
    job = data["job"]
    return {
        "META": nowrap_months(html.escape(f"{shorts} · {months[0][0]} to {months[-1][0]} · "
                                          f"{len(PARK_ORDER) * len(months)} park-months")),
        "BOOKINGS_N": str(lowered["bookings"]), "NEWS_N": str(lowered["news"]),
        "HELD_N": held.group(1), "HELD_RANGE": nowrap_months(f"{held.group(2)} to {held.group(3)}"),
        "ORDER_TIMES": html.escape(db.ORDER_TIMES.replace("YELL", "Yellowstone").replace("8-FY", "8–FY")),
        "NOT_CAUSES": html.escape(db.NOT_CAUSES),
        "JOB_DATE": job["date"], "JOB_TASKS": str(len(job["tasks"])), "JOB_TIME": minutes(job["seconds"]),
        "JOB_AT_ONCE": str(job["at_once"]),
        "PIPELINE": pipeline(data, md),
    }


# ---------------------------------------------------------------- page

TEMPLATE = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>National Park demand signals</title>
<meta name="description" content="Do camping reservations and news coverage help anticipate monthly visits to five US National Parks? The results of a Databricks lakehouse project.">
<meta name="color-scheme" content="light">
<meta name="theme-color" content="#ffffff">
<meta property="og:title" content="National Park demand signals">
<meta property="og:description" content="Do camping reservations and news coverage help anticipate monthly visits to five US National Parks? The results of a Databricks lakehouse project.">
<link rel="icon" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 16 16'%3E%3Ccircle cx='8' cy='8' r='6' fill='%23257de0'/%3E%3C/svg%3E">
<link rel="stylesheet" href="@@LEAFLET_CSS@@" integrity="@@LEAFLET_CSS_SRI@@" crossorigin="anonymous">
<style>
:root {
  color-scheme: light;
  --page: #f9f9f9; --surface: #ffffff; --track: #f1f1f1; --hover: #f5f5f5;
  --ink: #191919; --ink-2: #666666; --hair: #e7e7e7; --axis: #c2c2c2;
  --border: rgba(11,11,11,.10); --border-strong: rgba(11,11,11,.16);
  --accent: #257de0; --accent-ink: #1b64be; --accent-wash: #e8f1fc;
  --base: #8a8a8a; --context: #c2c2c2; --good-ink: #006c10;
  --font: system-ui, -apple-system, "Segoe UI", sans-serif;
  --fs-hero: clamp(64px, 8vw, 88px); --fs-h1: clamp(32px, 4.4vw, 46px); --fs-h2: 26px;
  --s1: 4px; --s2: 8px; --s3: 12px; --s4: 16px; --s5: 24px; --s6: 32px; --s7: 48px; --s8: 72px;
  --r-sm: 6px; --r-md: 10px; --r-lg: 14px; --r-pill: 999px;
  --shadow-card: 0 1px 2px rgba(11,11,11,.04);
  --shadow-raised: 0 1px 2px rgba(11,11,11,.12), 0 0 0 1px rgba(11,11,11,.06);
  --maxw: 1120px; --gutter: 24px; --nav-h: 52px;
}
*, *::before, *::after { box-sizing: border-box; }
html { -webkit-text-size-adjust: 100%; }
body { margin: 0; background: var(--page); color: var(--ink); font: 400 15px/1.6 var(--font); }
.wrap { max-width: var(--maxw); margin: 0 auto; padding-inline: var(--gutter); }
h1, h2, h3 { text-wrap: balance; }
a { color: var(--accent-ink); text-decoration-thickness: 1px; text-underline-offset: 2px; }
p { margin: 0; }
:focus-visible { outline: 2px solid var(--accent); outline-offset: 2px; border-radius: 2px; }
.skip { position: absolute; left: -9999px; top: 8px; z-index: 2000; background: var(--surface); padding: 8px 12px; border-radius: var(--r-md); }
.skip:focus { left: 8px; }
.sr-only { position: absolute; width: 1px; height: 1px; overflow: hidden; clip: rect(0 0 0 0); white-space: nowrap; }

/* top bar */
.topnav { position: sticky; top: 0; z-index: 1100; height: var(--nav-h); background: rgba(255,255,255,.94);
  backdrop-filter: saturate(1.4) blur(8px); border-bottom: 1px solid var(--hair); }
.topnav .wrap { height: 100%; display: flex; align-items: center; gap: var(--s5); }
.brand { margin-right: auto; display: inline-flex; align-items: center; gap: var(--s2); font-size: 14px; font-weight: 600;
  color: var(--ink); text-decoration: none; white-space: nowrap; }
.brand-dot { width: 10px; height: 10px; border-radius: 50%; background: var(--accent); box-shadow: 0 0 0 3px var(--accent-wash); }
.topnav nav { display: flex; gap: var(--s5); }
.topnav nav a { position: relative; padding: 15px 0; font-size: 14px; color: var(--ink-2); text-decoration: none; }
.topnav nav a:hover, .topnav nav a[aria-current="true"] { color: var(--ink); }
.topnav nav a[aria-current="true"]::after { content: ""; position: absolute; left: 0; right: 0; bottom: -1px; height: 2px;
  border-radius: 2px; background: var(--ink); }

/* buttons */
.btn { display: inline-flex; align-items: center; gap: var(--s2); height: 40px; padding: 0 18px; border-radius: var(--r-md);
  font: 600 14px/1 var(--font); text-decoration: none; white-space: nowrap; }
.btn-primary { background: var(--ink); color: #fff; }
.btn-primary:hover { background: #333; }
.btn-ghost { background: var(--surface); color: var(--ink); box-shadow: inset 0 0 0 1px var(--border-strong); }
.btn-ghost:hover { background: var(--hover); }
.btn-sm { height: 32px; padding: 0 12px; font-size: 13px; }
.btn svg { width: 16px; height: 16px; fill: currentColor; }

/* hero */
.hero-band { background: var(--surface); border-bottom: 1px solid var(--hair); }
.hero-grid { display: grid; grid-template-columns: minmax(0, 1.45fr) minmax(0, 1fr); gap: var(--s7); align-items: center;
  padding-block: var(--s8) var(--s7); }
.eyebrow { margin-bottom: var(--s3); font-size: 12px; font-weight: 600; letter-spacing: .08em; text-transform: uppercase; color: var(--ink-2); }
h1 { margin: 0 0 var(--s4); font-size: var(--fs-h1); line-height: 1.06; font-weight: 700; letter-spacing: -0.028em; }
.question { font-size: 19px; line-height: 1.5; color: var(--ink); max-width: 44ch; }
.meta { margin-top: var(--s3); font-size: 13px; color: var(--ink-2); }
.signals { list-style: none; margin: var(--s5) 0; padding: 0; display: grid; gap: var(--s2); font-size: 14px; max-width: 58ch; color: var(--ink-2); }
.signals li { display: flex; gap: var(--s3); padding-top: var(--s2); border-top: 1px solid var(--hair); }
.signals b { flex: none; width: 104px; color: var(--ink); font-weight: 600; }
.actions { display: flex; flex-wrap: wrap; gap: var(--s2); }
.hero-answer { border-left: 1px solid var(--hair); padding-left: var(--s7); }
.hero-kicker { font-size: 12px; font-weight: 600; letter-spacing: .08em; text-transform: uppercase; color: var(--ink-2); }
.hero-figure { margin-top: var(--s2); font-size: var(--fs-hero); font-weight: 600; line-height: .95; letter-spacing: -0.04em; }
.hero-label { margin-top: var(--s3); font-size: 15px; color: var(--ink-2); max-width: 40ch; text-wrap: balance; }
.hero-stats { margin: var(--s5) 0 0; padding-top: var(--s4); border-top: 1px solid var(--hair); display: grid;
  grid-template-columns: 1fr 1fr; gap: var(--s4); }
.hero-stats dt { font-size: 12.5px; color: var(--ink-2); }
.hero-stats dd { margin: 2px 0 0; font-size: 13.5px; color: var(--ink-2); }
.hero-stats dd b { display: block; font-size: 24px; line-height: 1.25; font-weight: 600; letter-spacing: -0.015em; color: var(--ink); }

/* small figures inside a card */
.mini-stats { display: flex; flex-wrap: wrap; gap: var(--s3) var(--s6); margin: var(--s3) 0 var(--s4); }
.mini-stats div { min-width: 0; }
.mini-stats dt { font-size: 12.5px; color: var(--ink-2); }
.mini-stats dd { margin: 0; font-size: 20px; font-weight: 600; line-height: 1.3; letter-spacing: -0.01em; }
.mini-stats dd small { margin-left: 2px; font-size: 13px; font-weight: 400; letter-spacing: 0; color: var(--ink-2); }
.mini-stats .ok { display: inline-grid; place-items: center; width: 20px; height: 20px; margin-right: 6px; vertical-align: 2px;
  border-radius: 50%; background: #e6f6e9; color: var(--good-ink); font-size: 12px; font-weight: 700; }

/* sections and cards */
main > section { padding-top: var(--s8); scroll-margin-top: var(--nav-h); }
.section-head { margin-bottom: var(--s5); }
.kicker { font-size: 12px; font-weight: 600; letter-spacing: .08em; text-transform: uppercase; color: var(--ink-2); margin-bottom: var(--s2); }
h2 { margin: 0; font-size: var(--fs-h2); line-height: 1.2; font-weight: 700; letter-spacing: -0.018em; }
.section-sub { margin-top: var(--s2); color: var(--ink-2); max-width: 70ch; }
.stack { display: grid; gap: var(--s4); }
.card { background: var(--surface); border: 1px solid var(--border); border-radius: var(--r-lg); box-shadow: var(--shadow-card); padding: var(--s5); min-width: 0; }
.card-title { margin: 0; font-size: 16px; line-height: 1.35; font-weight: 600; }
.card-sub { margin-top: var(--s1); font-size: 14px; color: var(--ink-2); max-width: 78ch; }
.caption { margin-top: var(--s3); font-size: 13px; line-height: 1.55; color: var(--ink-2); max-width: 92ch; }
.card-foot { display: flex; flex-wrap: wrap; gap: var(--s2) var(--s5); margin: var(--s4) calc(-1 * var(--s5)) calc(-1 * var(--s5));
  padding: var(--s3) var(--s5); border-top: 1px solid var(--hair); }
.card-foot details { width: 100%; }
.chart { width: 100%; }
.js-plotly-plot .xtick text, .js-plotly-plot .ytick text { font-variant-numeric: tabular-nums; }

/* legends */
.legend { display: flex; flex-wrap: wrap; gap: 6px 20px; margin: var(--s3) 0 0; padding: 0; list-style: none; font-size: 13px; color: var(--ink-2); }
.legend li { display: inline-flex; align-items: center; gap: var(--s2); }
.card > .legend:first-child { margin-top: 0; }
.key-dot { width: 10px; height: 10px; border-radius: 50%; box-shadow: 0 0 0 2px var(--surface); }
.key-line { width: 18px; height: 2px; border-radius: 1px; }
.key-band { width: 18px; height: 10px; border-radius: 2px; background: rgba(11,11,11,.05); box-shadow: inset 0 0 0 1px rgba(11,11,11,.06); }
.k-base { background: var(--base); } .k-accent { background: var(--accent); } .k-context { background: var(--context); }
.key-line.k-accent { position: relative; }
.key-line.k-accent::after { content: ""; position: absolute; left: 5px; top: -3px; width: 8px; height: 8px; border-radius: 50%; background: var(--accent); }

/* the held-out panels */
.multiples { display: grid; grid-template-columns: 1fr 1fr; gap: var(--s6); margin-top: var(--s4); }
figure { margin: 0; min-width: 0; }
figcaption { display: flex; justify-content: space-between; align-items: baseline; flex-wrap: wrap; gap: 2px var(--s3);
  padding-bottom: var(--s2); margin-bottom: var(--s2); border-bottom: 1px solid var(--hair); font-size: 14px; }
figcaption strong { font-weight: 600; }
figcaption span { font-size: 13px; color: var(--ink-2); }
figcaption span b { color: var(--ink); font-weight: 600; }

/* disclosures and tables */
summary { display: inline-flex; align-items: center; gap: var(--s2); width: fit-content; cursor: pointer; list-style: none;
  font-size: 14px; font-weight: 600; color: var(--accent-ink); border-radius: var(--r-sm); }
summary::-webkit-details-marker { display: none; }
summary::before { content: ""; width: 6px; height: 6px; border: solid currentColor; border-width: 0 1.5px 1.5px 0; transform: rotate(-45deg); }
details[open] > summary::before { transform: rotate(45deg); }
.table-scroll { margin-top: var(--s3); max-height: 380px; overflow: auto; border: 1px solid var(--hair); border-radius: var(--r-md); }
table { width: 100%; border-collapse: separate; border-spacing: 0; font-size: 13.5px; }
th, td { padding: 8px 12px; text-align: left; vertical-align: top; border-bottom: 1px solid var(--hair); }
tbody tr:last-child td { border-bottom: 0; }
thead th { position: sticky; top: 0; z-index: 1; background: var(--surface); color: var(--ink-2); font-size: 12.5px; font-weight: 600; white-space: nowrap; }
tbody tr:hover td { background: var(--hover); }
td.n, th.n { text-align: right; font-variant-numeric: tabular-nums; white-space: nowrap; }
tr.sel td, td.sel, th.sel { background: var(--accent-wash); }
tr.sel td:first-child { box-shadow: inset 2px 0 0 var(--accent); }
th.sel { color: var(--ink); }

/* park picker */
.filter-row { position: sticky; top: var(--nav-h); z-index: 1050; background: var(--page); padding: var(--s3) 0; margin-bottom: var(--s2);
  transition: box-shadow .15s ease; }
.filter-row.stuck { box-shadow: 0 1px 0 var(--hair); }
.filter-inner { display: flex; align-items: center; gap: var(--s3); }
.filter-inner .label { font-size: 13px; font-weight: 600; color: var(--ink-2); }
.seg { display: inline-flex; gap: 2px; padding: 3px; max-width: 100%; overflow-x: auto; scrollbar-width: none;
  background: var(--track); border: 1px solid var(--hair); border-radius: var(--r-md); }
.seg::-webkit-scrollbar { display: none; }
.seg button { display: inline-flex; align-items: center; gap: var(--s2); height: 32px; padding: 0 14px; border: 0; border-radius: 8px;
  background: transparent; color: var(--ink-2); font: 400 14px/1 var(--font); white-space: nowrap; cursor: pointer; }
.seg button:hover { color: var(--ink); background: rgba(11,11,11,.04); }
.seg button[aria-pressed="true"] { background: var(--surface); color: var(--ink); box-shadow: var(--shadow-raised); }
.seg button::before { content: ""; flex: none; width: 8px; height: 8px; border-radius: 50%; background: var(--base); }
.seg button[aria-pressed="true"]::before { background: var(--accent); }
.seg button:focus-visible { outline-offset: 0; }
@media (forced-colors: active) {
  .seg button[aria-pressed="true"] { outline: 2px solid Highlight; }
  .key-dot, .key-line, .key-band, .seg button::before, tr.sel td, td.sel, th.sel { forced-color-adjust: none; }
  .park-label.is-selected { outline: 2px solid Highlight; }
}

/* map and facts */
.park-grid { display: grid; grid-template-columns: minmax(0, 1.15fr) minmax(0, 1fr); gap: var(--s4); }
.card.map-card { padding: 0; overflow: hidden; display: flex; }
#map { flex: 1; min-height: 400px; background: #eef0f1; font: inherit; }
#map .leaflet-tile-pane { filter: grayscale(1) brightness(1.03) contrast(.9); }
#map .leaflet-control-attribution { font-size: 11px; color: var(--ink-2); background: rgba(255,255,255,.92); padding: 1px 6px; border-top-left-radius: 6px; }
#map .leaflet-control-attribution a { color: var(--accent-ink); }
.park-label { padding: 2px 9px; border-radius: var(--r-pill); border: 1px solid var(--border); background: var(--surface); color: var(--ink-2);
  font: 600 12px/1.45 var(--font); box-shadow: 0 1px 2px rgba(11,11,11,.10); cursor: pointer; }
.park-label::before { display: none; }
.park-label.is-selected { background: var(--ink); border-color: var(--ink); color: #fff; }
.park-head { display: flex; align-items: center; gap: var(--s2); margin-bottom: var(--s4); }
.park-head .dot { width: 10px; height: 10px; border-radius: 50%; background: var(--accent); box-shadow: 0 0 0 3px var(--accent-wash); }
.park-head h3 { margin: 0; font-size: 20px; font-weight: 600; letter-spacing: -0.01em; }
.chip { padding: 2px 8px; border-radius: var(--r-pill); background: var(--track); color: var(--ink-2); font-size: 12px; font-weight: 600; }
.facts { margin: 0; display: grid; grid-template-columns: 1fr 1fr; gap: 1px; background: var(--hair); border: 1px solid var(--hair);
  border-radius: var(--r-md); overflow: hidden; }
.facts > div { background: var(--surface); padding: var(--s3) var(--s4); display: grid; grid-template-rows: subgrid; grid-row: span 3;
  row-gap: 2px; align-content: start; }  /* side-by-side cells line up label, value and note */
.facts > div:first-child { grid-column: 1 / -1; }
.facts dt { font-size: 12.5px; color: var(--ink-2); }
.facts dd { margin: 0; font-size: 20px; font-weight: 600; line-height: 1.3; letter-spacing: -0.01em; white-space: nowrap; }
.facts dd.note { font-size: 12.5px; font-weight: 400; line-height: 1.45; letter-spacing: 0; color: var(--ink-2); white-space: normal; }

/* lakehouse: the pipeline diagram (wide or narrow drawing), the Job run, the star tables */
.nw { white-space: nowrap; }
.pipe-svg { display: block; width: 100%; height: auto; }
.pipe-svg.narrow { display: none; max-width: 440px; margin-inline: auto; }
.pipe-svg text { font-family: var(--font); }
.pipe-svg .t { font-size: 13px; font-weight: 600; fill: var(--ink); }
.pipe-svg .s { font-size: 11.5px; fill: var(--ink-2); }
.pipe-svg .t.inv { fill: #ffffff; }
.pipe-svg .s.inv { fill: #d4d4d4; }
.pipe-svg .l { font-size: 11px; fill: var(--ink-2); }
.pipe-svg .bl { font-size: 11px; font-weight: 600; letter-spacing: .08em; fill: var(--ink-2); }
.pipe-svg .bt { font-size: 12px; font-weight: 600; fill: var(--ink-2); }
.pipe-svg .e { fill: none; stroke: var(--base); stroke-width: 1.25; stroke-linejoin: round; }
.pipe-svg .j { fill: var(--base); }
.b-laptop { fill: #f5f5f5; }
.b-cloud { fill: #f0f6fd; }
.n-src { fill: #ffffff; stroke: rgba(11,11,11,.18); }
.n-land, .n-out { fill: #ffffff; stroke: var(--accent); }
.n-bronze { fill: #f7ece1; stroke: #c4986f; }
.n-silver { fill: #eef1f4; stroke: #9fa9b4; }
.n-gold { fill: #fbf2d2; stroke: #c9a237; }
.n-star { fill: var(--ink); stroke: var(--ink); }
.n-box { fill: rgba(255,255,255,.55); stroke: rgba(11,11,11,.24); stroke-dasharray: 4 3; }
.multiples.tables { margin-top: var(--s3); }
.kpis { display: grid; grid-template-columns: repeat(5, minmax(0, 1fr)); gap: 1px; background: var(--hair); border: 1px solid var(--hair);
  border-radius: var(--r-lg); overflow: hidden; box-shadow: var(--shadow-card); }
.kpi { background: var(--surface); padding: var(--s5) var(--s4) var(--s4); }
.kpi .label { font-size: 13px; color: var(--ink-2); line-height: 1.4; }
.kpi .value { margin-top: var(--s2); font-size: 30px; font-weight: 600; line-height: 1.1; letter-spacing: -0.02em; }
.kpi .exact { margin-top: var(--s1); font-size: 12px; color: var(--ink-2); font-variant-numeric: tabular-nums; }
@media (max-width: 940px) {
  .pipe-svg.wide { display: none; }
  .pipe-svg.narrow { display: block; }
}
.stars { display: grid; grid-template-columns: 1fr 1fr; gap: var(--s4); margin-top: var(--s3); }
.stars h4 { margin: 0; font-size: 13px; font-weight: 600; }
.stars .table-scroll { max-height: none; margin-top: var(--s2); }

/* footer */
.site-foot { margin-top: var(--s8); background: var(--surface); border-top: 1px solid var(--hair); font-size: 13px; color: var(--ink-2); }
.site-foot .wrap { display: grid; gap: var(--s2); padding-block: var(--s5) var(--s6); }
.site-foot a { color: inherit; text-decoration-color: var(--axis); }
.site-foot a:hover { color: var(--ink); }

@media (prefers-reduced-motion: no-preference) {
  html { scroll-behavior: smooth; }
  .btn, .seg button, .topnav nav a, tbody td, summary::before { transition: background-color .15s ease, color .15s ease, box-shadow .15s ease, transform .15s ease; }
  details[open] > :not(summary) { animation: reveal .18s ease-out; }
  @keyframes reveal { from { opacity: 0; transform: translateY(-4px); } to { opacity: 1; transform: none; } }
}
@media (max-width: 960px) {
  .kpis { grid-template-columns: 1fr 1fr; }
  .kpi:last-child:nth-child(odd) { grid-column: 1 / -1; }
  .multiples { grid-template-columns: 1fr; gap: var(--s5); }
  .park-grid { grid-template-columns: 1fr; }
  #map { min-height: 340px; }
}
@media (max-width: 760px) {
  :root { --gutter: 16px; --nav-h: 48px; --fs-h2: 22px; --s8: 56px; }
  .brand { display: none; }
  .topnav nav { gap: var(--s4); margin-right: auto; }
  .hero-grid { grid-template-columns: 1fr; gap: var(--s5); padding-block: var(--s6); }
  .hero-answer { border-left: 0; padding-left: 0; border-top: 1px solid var(--hair); padding-top: var(--s5); }
  .question { font-size: 17px; }
  .signals li { flex-direction: column; gap: 0; }
  .card { padding: var(--s4); border-radius: 12px; }
  .card-foot { margin: var(--s3) calc(-1 * var(--s4)) calc(-1 * var(--s4)); padding: var(--s3) var(--s4); }
  .park-grid, .stars { grid-template-columns: 1fr; }
  .filter-inner .label { display: none; }
  #map { min-height: 280px; }
  .park-label:not(.is-selected) { visibility: hidden; }  /* the picker names every park; the map labels only the selected one */
  .mini-stats { gap: var(--s3) var(--s5); }
  table { font-size: 13px; }
  th, td { padding: 7px 10px; }
}
@media (max-width: 520px) {
  .facts { grid-template-columns: 1fr; }
  .facts dd:not(.note) { font-size: 18px; }
  .hero-stats dd b { font-size: 20px; }
}
</style>
</head>
<body>
<a class="skip" href="#answer">Skip to the results</a>
<div class="topnav"><div class="wrap">
  <a class="brand" href="#top"><span class="brand-dot" aria-hidden="true"></span><span class="brand-text">National Park demand signals</span></a>
  <nav aria-label="Sections"><a href="#answer">Answer</a><a href="#explore">Explore</a><a href="#lakehouse">Lakehouse</a></nav>
  <a class="btn btn-ghost btn-sm" href="@@REPO_URL@@">GitHub</a>
</div></div>

<header class="hero-band" id="top">
  <div class="wrap hero-grid">
    <div>
      <p class="eyebrow">Final project · Databricks lakehouse</p>
      <h1>National Park demand signals</h1>
      <p class="question">Do camping reservations and news coverage help explain or anticipate monthly visits to five US National Parks?</p>
      <p class="meta">@@META@@</p>
      <ul class="signals" aria-label="The two signals">
        <li><b>Reservations</b><span>camping, on the books at 00:00 UTC on day&nbsp;1 of the month</span></li>
        <li><b>News</b><span>the park's coverage in the month before</span></li>
      </ul>
      <div class="actions">
        <a class="btn btn-primary" href="@@REPO_URL@@"><svg viewBox="0 0 16 16" aria-hidden="true"><path d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27.68 0 1.36.09 2 .27 1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.013 8.013 0 0016 8c0-4.42-3.58-8-8-8z"/></svg>Source on GitHub</a>
        <a class="btn btn-ghost" href="#explore">Explore a park</a>
      </div>
    </div>
    <div class="hero-answer">
      <p class="hero-kicker">The answer</p>
      <div class="hero-figure">@@BOOKINGS_N@@ of 5</div>
      <p class="hero-label">parks where camping reservations at day&nbsp;1 lowered the held-out forecast error</p>
      <dl class="hero-stats">
        <div><dt>News of the month before</dt><dd><b>@@NEWS_N@@ of 5</b>parks, a descriptive result</dd></div>
        <div><dt>Held out</dt><dd><b>@@HELD_N@@ months</b>@@HELD_RANGE@@</dd></div>
      </dl>
    </div>
  </div>
</header>

<main>
<section id="answer" class="wrap" aria-labelledby="answer-h">
  <div class="section-head">
    <p class="kicker">The test</p>
    <h2 id="answer-h">Held-out forecast error, park by park</h2>
    <p class="section-sub">Monthly visits over @@HELD_N@@ held-out months, @@HELD_RANGE@@, forecast by the seasonal
    baseline alone and with one signal added. Lower is better.</p>
  </div>
  <div class="card">
    <ul class="legend">
      <li><span class="key-dot k-base"></span>Seasonal baseline</li>
      <li><span class="key-dot k-accent"></span>Baseline with the signal</li>
    </ul>
    <div class="multiples" id="multiples">
      <figure>
        <figcaption><strong>Camping bookings at day 1</strong><span id="n-bookings"></span></figcaption>
        <div id="chart-bookings" class="chart" role="img" aria-label="Held-out error per park, baseline against the baseline with camping bookings"></div>
      </figure>
      <figure>
        <figcaption><strong>News of the month before</strong><span id="n-news"></span></figcaption>
        <div id="chart-news" class="chart" role="img" aria-label="Held-out error per park, baseline against the baseline with news coverage"></div>
      </figure>
    </div>
    <p class="caption">MAPE: mean absolute percentage error. Both tests were pre-registered and ran once. Of the three
    parks where bookings lowered the error, only Zion's effect is more than twice its standard error. News is
    descriptive (3 parks were needed), and its matching precision, P = 0.50, is below the 0.90 bar.</p>
    <div class="card-foot"><details><summary>Show the numbers</summary><div class="table-scroll" tabindex="0" role="region"><table id="table-forecast"></table></div></details></div>
  </div>
</section>

<section id="explore" aria-labelledby="explore-h">
  <div class="wrap section-head">
    <p class="kicker">Explore</p>
    <h2 id="explore-h">One park at a time</h2>
    <p class="section-sub">Pick a park on the map or with the buttons.</p>
  </div>
  <div class="filter-row" id="filter-row">
    <div class="wrap filter-inner">
      <span class="label" id="park-filter-label">Park</span>
      <div class="seg" role="group" aria-labelledby="park-filter-label" id="park-filter"></div>
    </div>
  </div>
  <div class="wrap stack">
    <div class="park-grid">
      <div class="card map-card"><div id="map" role="region" aria-label="Map of the five parks; pick a park on the map or with the buttons above"></div></div>
      <div class="card">
        <div class="park-head"><span class="dot" aria-hidden="true"></span><h3 id="park-name"></h3><span class="chip" id="park-code"></span></div>
        <dl class="facts" id="park-facts"></dl>
      </div>
    </div>
    <p class="sr-only" id="park-status" aria-live="polite"></p>

    <div class="card">
      <h3 class="card-title" id="title-visits"></h3>
      <div id="chart-visits" class="chart" role="img"></div>
      <div class="card-foot"><details><summary>Show the numbers</summary><div class="table-scroll" tabindex="0" role="region"><table id="table-visits"></table></div></details></div>
    </div>

    <div class="card">
      <h3 class="card-title" id="title-rush"></h3>
      <dl class="mini-stats" id="rush-stats"></dl>
      <div id="chart-rush" class="chart" role="img"></div>
      <p class="caption">@@ORDER_TIMES@@</p>
      <div class="card-foot"><details><summary>Show the numbers</summary><div class="table-scroll" tabindex="0" role="region"><table id="table-rush"></table></div></details></div>
    </div>

    <div class="card">
      <h3 class="card-title" id="title-lead"></h3>
      <p class="card-sub">In-sample r of the reservations on the books N days before day 1 with that month's visits, both
      against the park's usual calendar month. @@NOT_CAUSES@@</p>
      <ul class="legend">
        <li><span class="key-line k-accent"></span><span id="lead-key"></span></li>
        <li><span class="key-line k-context"></span>Other parks</li>
        <li><span class="key-band"></span><span id="lead-band-key"></span></li>
      </ul>
      <div id="chart-lead" class="chart" role="img"></div>
      <p class="caption" id="lead-note" hidden></p>
      <div class="card-foot"><details><summary>Show the numbers</summary><div class="table-scroll" tabindex="0" role="region"><table id="table-lead"></table></div></details></div>
    </div>
  </div>
</section>

<section id="lakehouse" class="wrap" aria-labelledby="lake-h">
  <div class="section-head">
    <p class="kicker">How it was built</p>
    <h2 id="lake-h">From raw files to two star schemas</h2>
  </div>
  <div class="stack">
    <div class="kpis" id="tiles"></div>
    <div class="card" role="group" aria-labelledby="pipe-h">
      <h3 class="card-title" id="pipe-h">The pipeline</h3>
      <div style="margin-top: var(--s4)">
@@PIPELINE@@
      </div>
    </div>
    <div class="card">
      <h3 class="card-title">The Databricks Job run, @@JOB_DATE@@</h3>
      <dl class="mini-stats">
        <div><dt>Tasks</dt><dd><span class="ok" aria-hidden="true">✓</span>@@JOB_TASKS@@ of @@JOB_TASKS@@ <small>succeeded</small></dd></div>
        <div><dt>Start to end</dt><dd>@@JOB_TIME@@</dd></div>
        <div><dt>At most at once</dt><dd>@@JOB_AT_ONCE@@ tasks</dd></div>
      </dl>
      <ul class="legend">
        <li><span class="key-dot k-base"></span>One task after another</li>
        <li><span class="key-dot k-accent"></span>Ran at the same time</li>
      </ul>
      <div id="chart-job" class="chart" role="img" aria-label="Timeline of the Job's tasks, from the start of the run; the numbers are in the table below"></div>
      <div class="card-foot"><a href="@@REPO_URL@@/blob/main/@@RUN_REPORT@@">Run report</a><details><summary>Show the numbers</summary><div class="table-scroll" tabindex="0" role="region"><table id="table-job"></table></div></details></div>
    </div>
    <div class="card">
      <h3 class="card-title">Rows per table in the two star schemas</h3>
      <ul class="legend">
        <li><span class="key-dot k-accent"></span>Fact table</li>
        <li><span class="key-dot k-context"></span>Dimension table</li>
      </ul>
      <div class="multiples tables">
        <figure>
          <figcaption><strong>Monthly star</strong><span id="n-monthly"></span></figcaption>
          <div id="chart-monthly" class="chart" role="img" aria-label="Rows per table in the monthly star, on a log scale; the numbers are in the table below"></div>
        </figure>
        <figure>
          <figcaption><strong>Detail star</strong><span id="n-detail"></span></figcaption>
          <div id="chart-detail" class="chart" role="img" aria-label="Rows per table in the detail star, on a log scale; the numbers are in the table below"></div>
        </figure>
      </div>
      <div class="card-foot"><details><summary>Show the tables and their grain</summary>
        <div class="stars">
          <div><h4>Monthly star</h4><div class="table-scroll" tabindex="0" role="region"><table id="table-monthly"></table></div></div>
          <div><h4>Detail star</h4><div class="table-scroll" tabindex="0" role="region"><table id="table-detail"></table></div></div>
        </div>
      </details></div>
    </div>
  </div>
</section>
</main>

<footer class="site-foot">
  <div class="wrap">
    <p>Data: National Park Service visits · Recreation.gov (RIDB) reservations, as aggregates ·
    <a href="https://www.gdeltproject.org/">GDELT Project</a> news · <a href="https://www.google.com/trends">Google Trends</a>
    · NOAA NCEI weather · OPM federal holidays.</p>
    <p>Dashboard numbers as run on Databricks on 2026-12-03 · charts Plotly.js · map Leaflet, tiles
    © <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors ·
    <a href="@@REPO_URL@@">source on GitHub</a></p>
  </div>
</footer>

<script type="application/json" id="demo-data">@@DATA@@</script>
<script src="@@PLOTLY@@" integrity="@@PLOTLY_SRI@@" crossorigin="anonymous"></script>
<script src="@@LEAFLET_JS@@" integrity="@@LEAFLET_JS_SRI@@" crossorigin="anonymous"></script>
<script>
"use strict";
const D = JSON.parse(document.getElementById("demo-data").textContent);
const C = { ink: "#191919", ink2: "#666666", grid: "#e7e7e7", axis: "#c2c2c2", surface: "#ffffff",
            accent: "#257de0", wash: "rgba(37,125,224,0.10)", base: "#8a8a8a", context: "#c2c2c2", band: "rgba(11,11,11,0.05)" };
const FONT = 'system-ui, -apple-system, "Segoe UI", sans-serif';
const CONFIG = { displayModeBar: false, responsive: true };
const PARK = Object.fromEntries(D.parks.map(p => [p.code, p]));
const $ = id => document.getElementById(id);
const fmt = n => n.toLocaleString("en-US");
const signed = (x, d) => (x < 0 ? "−" : "") + Math.abs(x).toFixed(d);
const hh = h => String(h).padStart(2, "0");
const compact = n => n >= 1e6 ? +(n / 1e6).toFixed(n < 1e7 ? 2 : 1) + "M" : n >= 1e4 ? +(n / 1e3).toFixed(1) + "K" : fmt(n);
const fc = (code, signal) => D.forecast.find(x => x.park === code && x.signal === signal);
const smallR = months => D.small_r[String(months)];
let park = D.default_park;

function axis(extra) {
  return Object.assign({ gridcolor: C.grid, gridwidth: 1, linecolor: C.axis, showline: true, zeroline: false, ticks: "",
                         tickfont: { color: C.ink2, size: 12 }, title: { font: { color: C.ink2, size: 12.5 } },
                         automargin: true, fixedrange: true }, extra);
}
function layout(extra) {
  return Object.assign({ font: { family: FONT, size: 13, color: C.ink2 }, paper_bgcolor: C.surface,
                         plot_bgcolor: C.surface, margin: { l: 8, r: 16, t: 8, b: 8 }, showlegend: false,
                         hoverlabel: { bgcolor: C.surface, bordercolor: C.grid, font: { family: FONT, color: C.ink, size: 13 } },
                         hoverdistance: 40, spikedistance: -1 }, extra);
}
// the chart box keeps the layout's height: a resize that redraws a chart while Plotly resizes it would otherwise
// leave the box at height 0, under the next card
function plot(id, traces, lay) {
  const gd = $(id);
  gd.style.height = lay.height + "px";
  return Plotly.react(gd, traces, lay, CONFIG);
}
function el(tag, text, cls) {
  const e = document.createElement(tag);
  if (text !== undefined && text !== null) e.textContent = text;
  if (cls) e.className = cls;
  return e;
}
function fillTable(id, caption, header, body, numeric, selRow, selCol) {
  const t = $(id);
  t.replaceChildren();
  t.appendChild(el("caption", caption, "sr-only"));
  t.closest(".table-scroll").setAttribute("aria-label", caption);
  const cls = (i, sel) => [numeric[i] ? "n" : "", sel ? "sel" : ""].filter(Boolean).join(" ");
  const head = el("tr");
  header.forEach((h, i) => head.appendChild(el("th", h, cls(i, i === selCol))));
  const thead = el("thead"); thead.appendChild(head); t.appendChild(thead);
  const tbody = el("tbody");
  body.forEach((r, j) => {
    const tr = el("tr", null, selRow === j ? "sel" : "");
    r.forEach((c, i) => tr.appendChild(el("td", c, cls(i, i === selCol))));
    tbody.appendChild(tr);
  });
  t.appendChild(tbody);
}

// ---- the answer: two small multiples, one per signal, the parks in one order
const ORDER = D.forecast.filter(f => f.signal === "bookings").sort((a, b) => b.saved - a.saved).map(f => f.park);
const WITH = { bookings: "with bookings", news: "with news" };

const isNarrow = () => $("chart-bookings").clientWidth < 420;  // codes, and the differences only in the hover and the table
function drawPanel(signal, narrow) {
  const f = ORDER.map(p => fc(p, signal));
  const ys = ORDER.map(p => narrow ? PARK[p].short.replace("Great Smoky ", "Great Smoky<br>") : PARK[p].short);
  const cx = [], cy = [];
  f.forEach((x, i) => { cx.push(x.b, x.r, null); cy.push(ys[i], ys[i], null); });
  const traces = [
    { x: cx, y: cy, mode: "lines", line: { color: C.context, width: 2 }, hoverinfo: "skip" },
    { x: f.map(x => x.b), y: ys, mode: "markers", name: "seasonal baseline",
      marker: { size: 12, color: C.base, line: { color: C.surface, width: 2 } },
      hovertemplate: "<b>%{x:.2f}%</b>  seasonal baseline<extra></extra>" },
    { x: f.map(x => x.r), y: ys, mode: "markers", name: "baseline " + WITH[signal],
      marker: { size: 12, color: C.accent, line: { color: C.surface, width: 2 } },
      hovertemplate: "<b>%{x:.2f}%</b>  baseline " + WITH[signal] + "<extra></extra>" },
  ];
  const notes = narrow ? [] : f.map((x, i) => ({ x: Math.max(x.b, x.r), y: ys[i], xshift: 10, xanchor: "left", showarrow: false,
    text: x.saved > 0 ? x.saved.toFixed(2) + " lower" : x.saved < 0 ? (-x.saved).toFixed(2) + " higher" : "equal",
    font: { color: x.saved > 0 ? C.ink : C.ink2, size: 12 } }));
  plot("chart-" + signal, traces, layout({
    height: 240, hovermode: "y unified", annotations: notes, margin: { l: 8, r: narrow ? 14 : 84, t: 4, b: 8 },
    xaxis: axis({ range: [6, 24], dtick: 4, ticksuffix: "%", title: { text: "held-out error (MAPE)", font: { color: C.ink2, size: 12.5 } } }),
    yaxis: axis({ autorange: "reversed", showgrid: false, showline: false, showspikes: false,
                  tickfont: { color: C.ink, size: 13 } }) }), CONFIG);
  const n = f.filter(x => x.lowered).length;
  const head = $("n-" + signal); head.replaceChildren("lowered the error in ", el("b", n + " of 5"));
}
let narrowNow = null;
function drawForecast() {
  narrowNow = isNarrow();
  drawPanel("bookings", narrowNow);
  drawPanel("news", narrowNow);
  fillTable("table-forecast", "Held-out forecast error per park (MAPE, %), and its change with each signal",
            ["Park", "Baseline", "With bookings", "Change", "With news", "Change"],
            ORDER.map(c => { const b = fc(c, "bookings"), n = fc(c, "news");
              return [PARK[c].short, b.b.toFixed(2) + "%", b.r.toFixed(2) + "%", signed(-b.saved, 2),
                      n.r.toFixed(2) + "%", signed(-n.saved, 2)]; }), [0, 1, 1, 1, 1, 1]);
}
new ResizeObserver(() => { if (narrowNow !== null && isNarrow() !== narrowNow) drawForecast(); })
  .observe($("multiples"));

// ---- explore a park
const filter = $("park-filter");
D.parks.forEach(p => {
  const b = el("button", p.short); b.type = "button"; b.dataset.park = p.code;
  b.setAttribute("aria-pressed", String(p.code === park));
  b.addEventListener("click", () => selectPark(p.code));
  filter.appendChild(b);
});

const map = L.map("map", { zoomControl: false, dragging: false, touchZoom: false, doubleClickZoom: false, scrollWheelZoom: false,
                           boxZoom: false, keyboard: false, zoomSnap: 0.25 });
L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", { maxZoom: 10,
  attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors' }).addTo(map);
// the view comes first: permanent labels are drawn only on a map that has one
const PHONE = matchMedia("(max-width: 760px)");  // phones label only the selected park
const fitParks = () => {
  const pad = PHONE.matches ? [28, 28] : [56, 72];
  map.invalidateSize(); map.fitBounds(D.parks.map(p => [p.lat, p.lon]), { padding: pad });
};
fitParks();
new ResizeObserver(fitParks).observe($("map"));
const SIDE = { YELL: "right", YOSE: "bottom", ZION: "top", GRCA: "bottom", GRSM: "left" };
const OFFSET = { right: [12, 0], left: [-12, 0], top: [0, -12], bottom: [0, 12] };
const OFFSET_PARK = { GRCA: [0, 20] };  // clear of the Yosemite label
// larger invisible hit areas first, so that every visible dot sits above them; a label click reaches its marker
D.parks.forEach(p => L.circleMarker([p.lat, p.lon], { radius: 14, stroke: false, fillColor: C.surface, fillOpacity: 0 })
  .on("click", () => selectPark(p.code)).addTo(map));
const markers = {};
D.parks.forEach(p => {
  markers[p.code] = L.circleMarker([p.lat, p.lon], { radius: 7, color: C.surface, weight: 2, fillOpacity: 1, fillColor: C.base })
    .bindTooltip(p.short, { permanent: true, interactive: true, direction: SIDE[p.code],
                            offset: OFFSET_PARK[p.code] || OFFSET[SIDE[p.code]], className: "park-label" })
    .on("click", () => selectPark(p.code)).addTo(map);
});

function facts(code) {
  const months = D.visits[code];
  const v = months.reduce((s, m) => s + m[1], 0);
  const b = fc(code, "bookings"), n = fc(code, "news"), r = D.rush[code], s = D.signals[code];
  const lim = smallR(s.months).toFixed(2);
  const delta = x => x.saved > 0 ? "▼ " + x.saved.toFixed(2) + " points" :
                     x.saved < 0 ? "▲ " + (-x.saved).toFixed(2) + " points" : "no change";
  return [
    ["Recreation visits, " + months[0][0].slice(0, 4) + "–" + months[months.length - 1][0].slice(0, 4), fmt(v),
     months.length + " months"],
    ["Held-out error with bookings", b.b.toFixed(2) + "% → " + b.r.toFixed(2) + "%", delta(b)],
    ["Held-out error with news", n.b.toFixed(2) + "% → " + n.r.toFixed(2) + "%", delta(n)],
    ["In-sample r, day-1 bookings", signed(s.corr_bookings_day1, 3),
     Math.abs(s.corr_bookings_day1) < smallR(s.months) ? "too small to tell from 0" :
       "|r| below " + lim + " cannot be told from 0"],
    ["Busiest order hour, Pacific", hh(r.hour) + ":00–" + hh(r.hour) + ":59",
     r.hour_pct.toFixed(2) + "% of timed camping reservations"],
  ];
}

function compactAxis(max) {
  const raw = max / 4, p = 10 ** Math.floor(Math.log10(raw)), m = raw / p;
  const step = (m <= 1 ? 1 : m <= 2 ? 2 : m <= 2.5 ? 2.5 : m <= 5 ? 5 : 10) * p;
  const top = Math.ceil(max / step) * step, vals = [];
  for (let t = 0; t <= top + step / 2; t += step) vals.push(t);
  const text = vals.map(t => t === 0 ? "0" : top < 1e4 ? fmt(t) : t >= 1e6 ? +(t / 1e6).toFixed(2) + "M" : +(t / 1e3).toFixed(1) + "K");
  return { tickmode: "array", tickvals: vals, ticktext: text, range: [0, top * 1.02] };
}
const BANDS = [{ x0: "2020-03-01", x1: "2021-01-01", label: "2020 closures, left out", short: "closures" },
               { x0: "2024-01-01", x1: "2025-10-01", label: "21 held-out months", short: "held out" }];
const visitsNarrow = () => $("chart-visits").clientWidth < 640;
let visitsNarrowNow = null;

let rushGap = null;
function rushBargap() {
  const slot = Math.max(1, $("chart-rush").clientWidth - 64) / 24;
  return Math.min(0.6, Math.max(0.3, 1 - 22 / slot));  // bars of at most 22px that never fill their slot
}
function drawRush() {
  const p = PARK[park], h = D.hours[park], r = D.rush[park];
  $("title-rush").textContent = "When " + p.short + "'s timed camping reservations were made";
  const stats = $("rush-stats"); stats.replaceChildren();
  [["Timed camping reservations", fmt(r.timed), ""],
   ["Busiest hour of the month", r.cell_pct.toFixed(2) + "%", "day " + r.cell_day + ", " + hh(r.cell_hour) + ":00 Pacific"],
   ["Median days booked ahead", String(r.median_busiest), "at " + hh(r.hour) + ":00, " + r.median_other + " at other hours"]
  ].forEach(([k, v, s]) => {
    const dd = el("dd", v); if (s) dd.append(" ", el("small", s));
    const g = el("div"); g.append(el("dt", k), dd); stats.appendChild(g);
  });
  $("chart-rush").setAttribute("aria-label", "Share of " + p.short + "'s timed camping reservations by order hour; the numbers are in the table below");
  const hrs = h.map((_, i) => hh(i) + ":00"), span = i => hh(i) + ":00–" + hh(i) + ":59";
  const top = h.reduce((m, x, i) => x[0] > h[m][0] ? i : m, 0);
  const ticks = hrs.filter((_, i) => i % 3 === 0);
  rushGap = rushBargap();
  plot("chart-rush", [{ type: "bar", x: hrs, y: h.map(x => x[0]), customdata: h.map((x, i) => [fmt(x[1]), span(i)]),
    marker: { color: h.map((_, i) => i === top ? C.accent : C.context) },
    hovertemplate: "<b>%{y:.2f}%</b>  %{customdata[0]} reservations<br>%{customdata[1]} Pacific<extra></extra>" }],
    layout({ height: 280, bargap: rushGap, barcornerradius: 4, hovermode: "x", margin: { l: 8, r: 16, t: 20, b: 8 },
      annotations: [{ x: hrs[top], y: h[top][0], yshift: 4, yanchor: "bottom", showarrow: false,
                      text: h[top][0].toFixed(2) + "% at " + hrs[top], font: { color: C.ink, size: 12.5 } }],
      xaxis: axis({ type: "category", showgrid: false, tickvals: ticks,
                    title: { text: "order hour, Pacific time", font: { color: C.ink2, size: 12.5 } } }),
      yaxis: axis({ showline: false, ticksuffix: "%", rangemode: "tozero", range: [0, Math.max(...h.map(x => x[0])) * 1.12] }) }),
    CONFIG);
  fillTable("table-rush", "Timed camping reservations by order hour, " + p.short, ["Hour, Pacific", "Share", "Reservations"],
            h.map((x, i) => [span(i), x[0].toFixed(2) + "%", fmt(x[1])]), [0, 1, 1], top);
}
new ResizeObserver(() => { if (rushGap !== null && Math.abs(rushBargap() - rushGap) > 0.02) drawRush(); }).observe($("chart-rush"));

function drawPark() {
  const p = PARK[park];
  $("park-name").textContent = p.short;
  $("park-code").textContent = p.code;
  const dl = $("park-facts"); dl.replaceChildren();
  facts(park).forEach(([k, v, s]) => {
    const g = el("div"); g.append(el("dt", k), el("dd", v), el("dd", s, "note")); dl.appendChild(g);
  });
  D.parks.forEach(q => {
    const sel = q.code === park;
    markers[q.code].setStyle({ fillColor: sel ? C.accent : C.base, radius: sel ? 10 : 7 });
    if (sel) markers[q.code].bringToFront();
    markers[q.code].getTooltip().getElement().classList.toggle("is-selected", sel);
  });
  filter.querySelectorAll("button").forEach(b => b.setAttribute("aria-pressed", String(b.dataset.park === park)));
  const on = filter.querySelector('button[aria-pressed="true"]');  // keep it in view where the row scrolls (phones)
  filter.scrollLeft += on.getBoundingClientRect().left - filter.getBoundingClientRect().left - (filter.clientWidth - on.offsetWidth) / 2;
  drawVisits();
  drawRush();
  drawLead();
}

function drawVisits() {
  const p = PARK[park], v = D.visits[park];
  const vn = visitsNarrowNow = visitsNarrow();
  $("title-visits").textContent = "Monthly recreation visits to " + p.short;
  $("chart-visits").setAttribute("aria-label", "Monthly recreation visits to " + p.short + ", " + v[0][0] + " to " +
    v[v.length - 1][0] + "; the numbers are in the table below");
  plot("chart-visits", [{ x: v.map(m => m[0] + "-01"), y: v.map(m => m[1]), mode: "lines",
    line: { color: C.accent, width: 2 }, fill: "tozeroy", fillcolor: C.wash,
    hovertemplate: "<b>%{y:,}</b> visits<extra></extra>" }],
    layout({ height: 290, hovermode: "x", margin: { l: 8, r: 16, t: 24, b: 8 },
      shapes: BANDS.map(b => ({ type: "rect", xref: "x", yref: "paper", x0: b.x0, x1: b.x1, y0: 0, y1: 1,
                                 fillcolor: C.band, line: { width: 0 }, layer: "below" })),
      annotations: BANDS.map(b => ({ xref: "x", yref: "paper", x: b.x0, y: 1, xanchor: "left", yanchor: "bottom",
                                      xshift: 2, showarrow: false, text: vn ? b.short : b.label, font: { color: C.ink2, size: 11.5 } })),
      xaxis: axis({ type: "date", showgrid: false, showspikes: true, spikemode: "across", spikethickness: 1,
                    spikecolor: C.axis, spikedash: "solid", tickformat: "%Y", hoverformat: "%b %Y", tick0: "2015-01-01",
                    dtick: vn ? "M24" : "M12", range: [v[0][0] + "-01", v[v.length - 1][0] + "-01"] }),
      yaxis: axis(Object.assign({ showline: false }, compactAxis(Math.max(...v.map(m => m[1]))))) }),
    CONFIG);
  const MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  const years = [...new Set(v.map(m => m[0].slice(0, 4)))];
  fillTable("table-visits", "Monthly recreation visits to " + p.short, ["Year", ...MON],
            years.map(y => [y, ...v.filter(m => m[0].startsWith(y)).map(m => fmt(m[1]))]), [0, ...MON.map(() => 1)]);
}

// in-sample correlation by days before day 1
function drawLead() {
  const p = PARK[park];
  $("title-lead").textContent = "How far ahead bookings move with visits: " + p.short + " against the other parks";
  $("chart-lead").setAttribute("aria-label", "In-sample r by days before day 1, " + p.short +
    " against the other parks; the numbers are in the table below");
  const lim = smallR(D.signals[park].months);
  const note = $("lead-note"); note.textContent = D.notes[park] || ""; note.hidden = !D.notes[park];
  $("lead-key").textContent = p.short;
  $("lead-band-key").textContent = "|r| below about " + lim.toFixed(2) + ": cannot be told from 0 for " + p.short +
    " (" + D.signals[park].months + " independent months)";
  const others = D.parks.filter(q => q.code !== park);
  const traces = others.map(q => ({ x: D.lead[q.code].map(x => x[0]), y: D.lead[q.code].map(x => x[1]), mode: "lines",
    line: { color: C.context, width: 2 }, customdata: D.lead[q.code].map(x => signed(x[1], 3)),
    hovertemplate: "%{customdata}  " + q.short + "<extra></extra>" }));
  const L0 = D.lead[park];
  traces.push({ x: L0.map(x => x[0]), y: L0.map(x => x[1]), mode: "lines+markers", line: { color: C.accent, width: 2 },
    marker: { size: 9, color: C.accent, line: { color: C.surface, width: 2 } }, customdata: L0.map(x => signed(x[1], 3)),
    hovertemplate: "<b>%{customdata}  " + p.short + "</b><extra></extra>" });
  plot("chart-lead", traces, layout({ height: 300, hovermode: "x unified", hoverdistance: -1,
    margin: { l: 8, r: 16, t: 8, b: 8 },
    shapes: [{ type: "rect", xref: "paper", yref: "y", x0: 0, x1: 1, y0: -lim, y1: lim, fillcolor: C.band,
               line: { width: 0 }, layer: "below" }],
    xaxis: axis({ tickvals: [0, 30, 60, 90, 120, 150], showgrid: false, showspikes: true, spikemode: "across",
                  spikethickness: 1, spikecolor: C.axis, spikedash: "solid",
                  title: { text: "days before day 1 of the month", font: { color: C.ink2, size: 12.5 } } }),
    yaxis: axis({ showline: false, zeroline: true, zerolinecolor: C.axis, zerolinewidth: 1, dtick: 0.25, tickformat: ".2f" }) }),
    CONFIG);
  const cols = [park, ...others.map(q => q.code)];
  fillTable("table-lead", "In-sample r by days before day 1, " + p.short + " first",
            ["Days before day 1", ...cols.map(c => "r, " + PARK[c].short)],
            L0.map((x, i) => [String(x[0]), ...cols.map(c => signed(D.lead[c][i][1], 3))]),
            [1, ...cols.map(() => 1)], null, 1);
}

function selectPark(code) { park = code; drawPark(); $("park-status").textContent = "Showing " + PARK[code].name; }
new ResizeObserver(() => { if (visitsNarrowNow !== null && visitsNarrow() !== visitsNarrowNow) drawVisits(); }).observe($("chart-visits"));

// ---- the lakehouse
const H = D.heft;
[["News archive scanned", H.tb_decompressed.toFixed(2) + " TB", H.tb_downloaded.toFixed(2) + " TB downloaded"],
 ["News records read", compact(H.gkg_records), fmt(H.gkg_records)],
 ["Park news matches", compact(H.news_matches), fmt(H.news_matches)],
 ["Reservations", compact(H.reservations), fmt(H.reservations) + " with a stay start date"],
 ["Recreation visits", compact(H.visits), fmt(H.visits)]
].forEach(([label, value, exact]) => {
  const t = el("div", null, "kpi");
  t.append(el("div", label, "label"), el("div", value, "value"), el("div", exact, "exact"));
  $("tiles").appendChild(t);
});

// rows per table, a log scale shared by the two stars; narrow boxes get fewer ticks and break long table names
const LOG_TICKS = [1, 10, 100, 1e3, 1e4, 1e5, 1e6, 1e7], LOG_TEXT = ["1", "10", "100", "1K", "10K", "100K", "1M", "10M"];
const tight = () => $("chart-detail").clientWidth < 440, jobTight = () => $("chart-job").clientWidth < 440;
let tightNow = null, jobTightNow = null;
function drawTables() {
  const nar = tight();
  ["monthly", "detail"].forEach(star => {
    const t = D.tables.filter(x => x.star === star);
    const names = t.map(x => nar && x.table.length > 18 ? x.table.replace(/_(?=[^_]+$)/, "_<br>") : x.table);
    $("n-" + star).replaceChildren(el("b", String(t.length)), " tables");
    plot("chart-" + star, [{ type: "bar", orientation: "h", y: t.map(x => x.table), x: t.map(x => x.rows),
      marker: { color: t.map(x => x.table.startsWith("fact_") ? C.accent : C.context) },
      text: t.map(x => compact(x.rows)), textposition: "outside", cliponaxis: false,
      textfont: { color: C.ink, size: 12 }, customdata: t.map(x => [fmt(x.rows), x.grain]),
      hovertemplate: "<b>%{y}</b>  %{customdata[0]} rows<br>one row per %{customdata[1]}<extra></extra>" }],
      layout({ height: 36 + 30 * t.length, bargap: 0.38, barcornerradius: 4, hovermode: "closest",
        margin: { l: 8, r: 52, t: 4, b: 8 },
        xaxis: axis({ type: "log", range: [0, 7.3], tickangle: 0, tickvals: LOG_TICKS.filter((_, i) => !nar || i % 2 === 0),
                      ticktext: LOG_TEXT.filter((_, i) => !nar || i % 2 === 0) }),
        yaxis: axis({ type: "category", autorange: "reversed", showgrid: false, showline: false,
                      tickvals: t.map(x => x.table), ticktext: names, tickfont: { color: C.ink, size: nar ? 11.5 : 12.5 } }) }),
      CONFIG);
    fillTable("table-" + star, (star === "monthly" ? "Monthly" : "Detail") + " star tables", ["Table", "Grain", "Rows"],
              t.map(x => [x.table, x.grain, fmt(x.rows)]), [0, 0, 1]);
  });
}

// the Job run: one bar per task, from its start to its end
const mmss = s => s < 60 ? Math.round(s) + " s" : Math.floor(s / 60) + " min " + String(Math.round(s % 60)).padStart(2, "0") + " s";
function drawJob() {
  const t = D.job.tasks, nar = jobTightNow = jobTight();
  plot("chart-job", [{ type: "bar", orientation: "h", y: t.map(x => x.notebook), base: t.map(x => x.start / 60),
    x: t.map(x => (x.end - x.start) / 60), marker: { color: t.map(x => x.parallel ? C.accent : C.base) },
    text: t.map(x => mmss(x.seconds)), textposition: "outside", cliponaxis: false,
    textfont: { color: C.ink, size: nar ? 11 : 12 },
    customdata: t.map(x => [mmss(x.seconds), x.start_utc, x.end_utc]),
    hovertemplate: "<b>%{y}</b>  %{customdata[0]}<br>%{customdata[1]}–%{customdata[2]} UTC<extra></extra>" }],
    layout({ height: 340, bargap: 0.34, barcornerradius: 4, hovermode: "closest",
      margin: { l: 8, r: nar ? 62 : 72, t: 4, b: 8 },
      xaxis: axis({ range: [0, D.job.seconds / 60], dtick: nar ? 4 : 2,
                    title: { text: "minutes from the start of the run", font: { color: C.ink2, size: 12.5 } } }),
      yaxis: axis({ type: "category", autorange: "reversed", showgrid: false, showline: false,
                    tickfont: { color: C.ink, size: nar ? 11.5 : 12.5 } }) }), CONFIG);
  fillTable("table-job", "Tasks of the Job run on " + D.job.date + ", in the order they started",
            ["Notebook", "After", "Start, UTC", "End, UTC", "Seconds"],
            t.map(x => [x.notebook, x.depends_on.join(", ") || "–", x.start_utc, x.end_utc, x.seconds.toFixed(1)]),
            [0, 0, 1, 1, 1]);
}
new ResizeObserver(() => { if (tightNow !== null && tight() !== tightNow) { tightNow = tight(); drawTables(); } })
  .observe($("chart-detail"));
new ResizeObserver(() => { if (jobTightNow !== null && jobTight() !== jobTightNow) drawJob(); }).observe($("chart-job"));

// ---- the top bar follows the section in view; the park row shows a hairline once it sticks
const navLinks = [...document.querySelectorAll(".topnav nav a")];
const spy = new IntersectionObserver(es => es.forEach(e => {
  if (e.isIntersecting) navLinks.forEach(a => a.hash === "#" + e.target.id ? a.setAttribute("aria-current", "true") : a.removeAttribute("aria-current"));
}), { rootMargin: "-45% 0px -50% 0px" });
document.querySelectorAll("main > section[id], #top").forEach(s => spy.observe(s));
const row = $("filter-row");
const stickWatch = () => row.classList.toggle("stuck", row.getBoundingClientRect().top <= document.querySelector(".topnav").offsetHeight + 0.5 &&
                                              $("explore").getBoundingClientRect().bottom > row.offsetHeight + 60);
window.addEventListener("scroll", stickWatch, { passive: true });

drawForecast();
drawPark();
drawTables();
drawJob();
tightNow = tight();
stickWatch();
// each chart follows its own box, also when that changes without a window resize event
const fit = new ResizeObserver(es => es.forEach(e => { if (e.target.layout) Plotly.Plots.resize(e.target); }));
document.querySelectorAll(".chart").forEach(c => fit.observe(c));
</script>
</body>
</html>
"""


def build() -> str:
    md = (ROOT / "README.md").read_text(encoding="utf-8")
    data = page_data()
    check_data(data, md)
    page = TEMPLATE
    for key, value in texts(data, md).items():
        page = page.replace(f"@@{key}@@", value)
    for key, (url, sri) in {"PLOTLY": PLOTLY, "LEAFLET_JS": LEAFLET_JS, "LEAFLET_CSS": LEAFLET_CSS}.items():
        page = page.replace(f"@@{key}_SRI@@", sri).replace(f"@@{key}@@", url)
    page = page.replace("@@REPO_URL@@", REPO_URL).replace("@@RUN_REPORT@@", RUN_REPORT)
    assert (ROOT / RUN_REPORT).exists(), RUN_REPORT
    page = page.replace("@@DATA@@", json.dumps(data, ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/"))
    assert "@@" not in page, re.findall(r"@@\w+@@", page)
    assert not EMAIL.search(page), EMAIL.search(page).group(0)
    return page


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--check", action="store_true", help="compare with the committed files, write nothing")
    args = parser.parse_args()
    page = build()
    if args.check:
        ok = OUT.exists() and OUT.read_text(encoding="utf-8") == page and NOJEKYLL.exists()
        print(f"{OUT.relative_to(ROOT).as_posix()}: {len(page):,} characters")
        print("demo page matches its sources" if ok else
              "demo page differs from its sources: run src/demo_build.py and commit docs/index.html and docs/.nojekyll")
        return 0 if ok else 1
    OUT.write_bytes(page.encode("utf-8"))
    NOJEKYLL.write_bytes(b"")
    print(f"wrote {OUT.relative_to(ROOT).as_posix()} ({len(page):,} characters) and {NOJEKYLL.relative_to(ROOT).as_posix()}")
    print(f"once GitHub Pages serves main /docs, the page is at {PAGES_URL}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
