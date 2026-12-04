"""Build the no-login demo page, docs/index.html, from files committed in the repository.

The page is static: GitHub Pages serves it from the docs folder, and a viewer needs no Databricks account. It reads
only committed files, all of them aggregates:
- docs/star_runs/dashboard/*.csv: the datasets of the AI/BI dashboard, as 12_dashboard_check ran them on Databricks;
- src/ingest/parks.py: the park names and coordinates;
- README.md: the problem, the findings, the limits and the data credits, word for word;
- src/dashboard_build.py: the notes that go with the dashboard's charts, so that the page and the dashboard say the
  same thing.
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
PARK_ORDER = ["GRCA", "GRSM", "YELL", "YOSE", "ZION"]
DEFAULT_PARK = "YOSE"

PLOTLY = ("https://cdn.jsdelivr.net/npm/plotly.js-basic-dist-min@2.35.2/plotly-basic.min.js",
          "sha384-wQ3lfCxuvLfhHGiSdHF5+e3NZ1zNwEMd8/nII+K7VKChF9llO/OwOcn/aVRkB7az")
LEAFLET_JS = ("https://cdn.jsdelivr.net/npm/leaflet@1.9.4/dist/leaflet.js",
              "sha384-cxOPjt7s7Iz04uaHJceBmS+qpjv2JkIHNVcuOrM+YHwZOmJGBXI00mdUXEq65HTH")
LEAFLET_CSS = ("https://cdn.jsdelivr.net/npm/leaflet@1.9.4/dist/leaflet.css",
               "sha384-sHL9NAb7lN7rfvG5lfHpm643Xkcjzp4jFvuavGOndn6pjVqS6ny56CAt3nsEVT4H")
EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")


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


def page_data() -> dict:
    """Everything the charts draw, from the committed dataset CSVs and parks.py."""
    heft = {k: num(v) for k, v in rows("heft")[0].items()}
    forecast = [{"park": r["park_code"], "signal": r["signal"], "b": num(r["mape_b"]), "r": num(r["mape_r"]),
                 "saved": num(r["mape_reduction"]), "months": num(r["held_out_months"]),
                 "months_r_lower": num(r["months_r_lower"]),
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
        lead[r["park_code"]].append([num(r["days_before_day1"]), num(r["corr_vs_usual_month"]),
                                     num(r["share_of_day1_book"]), num(r["months"])])
    signals = {r["park_code"]: {k: num(v) for k, v in r.items() if k != "park_code"}
               for r in rows("q07_signal_comparison")}
    tables = [{"star": r["star"], "table": r["table_name"], "grain": r["grain"], "rows": num(r["row_count"])}
              for r in rows("star_tables")]
    ladder = [{"measure": r["measure"], "all": num(r["transaction_all_dates"]),
               "tx": num(r["transaction_2015_2025"]), "day": num(r["day_level_2015_2025"]),
               "month": num(r["month_level_2015_2025"])} for r in rows("grain_ladder")]
    parks = [{"code": p, "name": PARKS[p]["name"], "short": PARKS[p]["name"].replace(" National Park", ""),
              "lat": PARKS[p]["latitude"], "lon": PARKS[p]["longitude"]} for p in PARK_ORDER]
    return {"parks": parks, "default_park": DEFAULT_PARK, "heft": heft, "forecast": forecast, "visits": visits,
            "hours": hours, "rush": rush, "lead": lead, "signals": signals, "tables": tables, "ladder": ladder}


def check_data(data: dict) -> None:
    """The data must be complete and agree with the answer the texts give."""
    for p in PARK_ORDER:
        assert len(data["visits"][p]) == 132, (p, "visits")
        assert all(h is not None for h in data["hours"][p]), (p, "hours")
        assert len(data["lead"][p]) == 6, (p, "lead")
        assert p in data["rush"] and p in data["signals"], p
    for signal, parks in (("bookings", 3), ("news", 2)):
        got = [f for f in data["forecast"] if f["signal"] == signal]
        assert len(got) == 5 and sum(f["lowered"] for f in got) == parks, (signal, got)
        assert all(f["lowered"] == (round(f["b"], 2) > round(f["r"], 2)) for f in got), signal
    answer = db.TITLE_LINES[-1]
    assert "in 3 of 5 parks" in answer and "in 2 of 5" in answer, answer
    assert len(data["tables"]) == 13 and len(data["ladder"]) == 3


# ---------------------------------------------------------------- README text as HTML

def link_target(target: str) -> str:
    """A README link, made absolute: repository files open on GitHub."""
    if target.startswith(("http://", "https://")):
        return target
    if target.startswith("#"):
        return f"{REPO_URL}#{target[1:]}"
    path, _, frag = target.partition("#")
    kind = "tree" if path.endswith("/") else "blob"
    return f"{REPO_URL}/{kind}/main/{path.rstrip('/')}" + (f"#{frag}" if frag else "")


def inline(md: str) -> str:
    """Markdown inline (bold, code, links, bare URLs) to HTML, everything else escaped."""
    out = html.escape(md, quote=False)
    out = re.sub(r"`([^`]+)`", r"<code>\1</code>", out)
    out = re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", out)
    out = re.sub(r"\[([^\]]+)\]\(([^)\s]+)\)",
                 lambda m: f'<a href="{html.escape(link_target(html.unescape(m.group(2))))}">{m.group(1)}</a>', out)
    return re.sub(r'(?<![">])(https?://[^\s<)]+[^\s<).,])', r'<a href="\1">\1</a>', out)


def readme_section(md: str, heading: str) -> str:
    start = md.index(f"\n## {heading}\n") + len(f"\n## {heading}\n")
    end = md.find("\n## ", start)
    return md[start:end if end != -1 else len(md)].strip("\n")


def blocks(text: str) -> list:
    """Paragraphs and bullet lists of a README passage: [("p", text) | ("ul", [items])]."""
    out = []
    for line in text.split("\n"):
        if not line.strip():
            out.append(None)
        elif line.startswith("- "):
            if not out or not out[-1] or out[-1][0] != "ul":
                out.append(("ul", []))
            out[-1][1].append(line[2:].strip())
        elif line.startswith("  ") and out and out[-1] and out[-1][0] == "ul":
            out[-1][1][-1] += " " + line.strip()
        elif out and out[-1] and out[-1][0] == "p":
            out[-1] = ("p", out[-1][1] + " " + line.strip())
        else:
            out.append(("p", line.strip()))
    return [b for b in out if b]


def to_html(text: str) -> str:
    parts = []
    for kind, body in blocks(text):
        if kind == "p":
            parts.append(f"<p>{inline(body)}</p>")
        else:
            parts.append("<ul>" + "".join(f"<li>{inline(item)}</li>" for item in body) + "</ul>")
    return "\n".join(parts)


def notes(lines: list) -> str:
    """The bullets of a dashboard note (src/dashboard_build.py), without its heading, as HTML."""
    return to_html("\n".join(line for line in lines if not line.startswith("#")))


def texts() -> dict:
    md = (ROOT / "README.md").read_text(encoding="utf-8")
    overview = readme_section(md, "Project overview")
    problem = overview[overview.index("**Problem.**"): overview.index("**Solution.**")]
    findings = readme_section(md, "Findings and conclusions")
    conclusions, limits = findings.split("\nLimits:\n")
    return {
        "PROBLEM": to_html(problem),
        "ANSWER": inline(db.TITLE_LINES[-1].replace("**Answer.** ", "")),
        "CONCLUSIONS": to_html(conclusions),
        "LIMITS": to_html(limits),
        "CREDITS": to_html(readme_section(md, "Acknowledgments")),
        "HELD_OUT_NOTES": to_html("\n".join(
            ["- Each row joins B's MAPE (grey) to R's (blue) over the 21 held-out months, 2024-01 to 2025-09. R "
             "left of B: the signal lowered the error."] + [line for line in db.HELD_OUT_READ[3:]])),
        "RUSH_NOTES": notes(db.HOUR_READ),
        "LEAD_NOTES": notes(db.Q02_READ),
        "LEAD_INTRO": inline(db.IN_SAMPLE_LINES[-1]),
        "Q07_NOTES": notes(db.Q07_NOTES),
        "VISITS_NOTE": inline("Recreation visits as the National Park Service publishes them, one total per park "
                              "and month."),
    }


# ---------------------------------------------------------------- page

TEMPLATE = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>National Park demand signals: a demo</title>
<meta name="description" content="Do camping reservations and news coverage help anticipate monthly visits to five US National Parks? An interactive summary of a Databricks lakehouse project.">
<link rel="stylesheet" href="@@LEAFLET_CSS@@" integrity="@@LEAFLET_CSS_SRI@@" crossorigin="anonymous">
<style>
:root {
  color-scheme: light;
  --page: #f9f9f9; --surface: #ffffff; --ink: #191919; --ink-2: #666666; --grid: #e7e7e7; --axis: #c2c2c2;
  --border: rgba(11,11,11,0.10); --accent: #257de0; --accent-wash: #e8f1fc; --base: #8a8a8a;
  --font: system-ui, -apple-system, "Segoe UI", sans-serif;
}
* { box-sizing: border-box; }
body { margin: 0; background: var(--page); color: var(--ink); font: 15px/1.55 var(--font); }
a { color: #1b64be; }
code { font-size: 0.92em; background: #f1f1f1; padding: 0 4px; border-radius: 4px; }
.wrap { max-width: 1080px; margin: 0 auto; padding: 0 20px; }
header { background: var(--surface); border-bottom: 1px solid var(--border); }
header .wrap { padding-top: 28px; padding-bottom: 24px; }
.eyebrow { color: var(--ink-2); font-size: 13px; letter-spacing: 0.04em; text-transform: uppercase; margin: 0 0 6px; }
h1 { font-size: 30px; line-height: 1.2; margin: 0 0 10px; }
h2 { font-size: 22px; margin: 0 0 6px; }
h3 { font-size: 16px; margin: 0 0 6px; }
.lede { max-width: 820px; color: var(--ink); margin: 0 0 14px; }
.links { display: flex; flex-wrap: wrap; gap: 10px; margin: 0; padding: 0; list-style: none; }
.links a { display: inline-block; padding: 6px 12px; border: 1px solid var(--border); border-radius: 8px;
  text-decoration: none; color: var(--ink); background: var(--surface); font-size: 14px; }
.links a:hover { background: var(--accent-wash); }
section { padding: 32px 0 8px; }
.card { background: var(--surface); border: 1px solid var(--border); border-radius: 12px; padding: 20px; margin: 14px 0; }
.sub { color: var(--ink-2); margin: 0 0 12px; max-width: 860px; }
.hero { display: grid; grid-template-columns: minmax(220px, 300px) 1fr; gap: 24px; align-items: center; }
.hero-figure { font-size: 64px; font-weight: 600; line-height: 1; }
.hero-label { color: var(--ink-2); margin-top: 8px; }
.tiles { display: grid; grid-template-columns: repeat(3, 1fr); gap: 12px; }
.tile { background: var(--surface); border: 1px solid var(--border); border-radius: 12px; padding: 14px 16px; }
.tile .value { font-size: 26px; font-weight: 600; line-height: 1.2; }
.tile .label { color: var(--ink-2); font-size: 13.5px; margin-top: 4px; }
.chart-title { font-weight: 600; margin: 0 0 2px; }
.chart { width: 100%; }
.notes { color: var(--ink-2); font-size: 14px; }
.notes ul { padding-left: 20px; margin: 8px 0 0; }
.notes p { margin: 8px 0 0; }
details { margin-top: 10px; font-size: 14px; }
summary { cursor: pointer; color: #1b64be; }
.scroll { overflow-x: auto; }
table { border-collapse: collapse; width: 100%; margin-top: 8px; font-size: 14px; }
th, td { text-align: left; padding: 6px 10px; border-bottom: 1px solid var(--grid); vertical-align: top; }
th { color: var(--ink-2); font-weight: 600; }
td.n, th.n { text-align: right; font-variant-numeric: tabular-nums; white-space: nowrap; }
tr.sel td { background: var(--accent-wash); }
.toggle, .filter { display: inline-flex; border: 1px solid var(--border); border-radius: 8px; overflow: hidden;
  background: var(--surface); flex-wrap: wrap; }
.toggle button, .filter button { font: inherit; font-size: 14px; border: 0; background: transparent; color: var(--ink);
  padding: 7px 14px; cursor: pointer; border-right: 1px solid var(--border); }
.toggle button:last-child, .filter button:last-child { border-right: 0; }
.toggle button[aria-pressed="true"], .filter button[aria-pressed="true"] { background: var(--accent); color: #fff; }
.toggle button:focus-visible, .filter button:focus-visible { outline: 2px solid var(--accent); outline-offset: -2px; }
.filter-row { display: flex; align-items: center; gap: 12px; flex-wrap: wrap; margin: 6px 0 4px;
  position: sticky; top: 0; z-index: 1000; background: var(--page); padding: 10px 0; }
.filter-row .label { color: var(--ink-2); font-size: 14px; }
.two { display: grid; grid-template-columns: 1.25fr 1fr; gap: 16px; align-items: stretch; }
#map { height: 360px; border-radius: 10px; border: 1px solid var(--border); }
.park-label { background: var(--surface); border: 1px solid var(--border); box-shadow: none; color: var(--ink);
  font: 600 12px var(--font); padding: 1px 6px; }
.park-label::before { display: none; }
dl.facts { display: grid; grid-template-columns: 1fr; gap: 10px; margin: 10px 0 0; }
dl.facts dt { color: var(--ink-2); font-size: 13px; }
dl.facts dd { margin: 0; font-size: 15px; }
dl.facts dd strong { font-size: 18px; }
.prose p, .prose li { max-width: 900px; }
.prose ul { padding-left: 20px; }
footer { color: var(--ink-2); font-size: 13.5px; padding: 24px 0 40px; }
footer p { max-width: 900px; }
@media (max-width: 760px) {
  .hero, .two { grid-template-columns: 1fr; }
  .tiles { grid-template-columns: 1fr 1fr; }
  h1 { font-size: 24px; }
  .hero-figure { font-size: 52px; }
}
</style>
</head>
<body>
<header>
  <div class="wrap">
    <p class="eyebrow">Data engineering final project · Databricks lakehouse</p>
    <h1>National Park demand signals</h1>
    <div class="lede">@@PROBLEM@@</div>
    <ul class="links">
      <li><a href="@@REPO_URL@@">Repository on GitHub</a></li>
      <li><a href="@@REPO_URL@@#architecture">Architecture</a></li>
      <li><a href="@@REPO_URL@@/blob/main/docs/queries.md">The eight queries</a></li>
      <li><a href="@@REPO_URL@@/tree/main/databricks/dashboard">The AI/BI dashboard as code</a></li>
    </ul>
  </div>
</header>

<main class="wrap">
<section id="answer" aria-labelledby="answer-h">
  <h2 id="answer-h">The answer</h2>
  <div class="card hero">
    <div>
      <div class="hero-figure" id="hero-figure"></div>
      <div class="hero-label">parks where camping reservations on the books at day 1 lowered the held-out forecast error</div>
    </div>
    <p style="margin:0">@@ANSWER@@</p>
  </div>
  <div class="card">
    <div style="display:flex; justify-content:space-between; align-items:flex-start; gap:12px; flex-wrap:wrap">
      <div>
        <p class="chart-title">Held-out forecast error by park: seasonal baseline B against R, the baseline with a signal</p>
        <p class="sub" style="margin:0">Pre-registered tests A2 (bookings) and the news test, 21 held-out months; lower is better.</p>
      </div>
      <div class="toggle" role="group" aria-label="Signal">
        <button type="button" data-signal="bookings" aria-pressed="true">Bookings</button>
        <button type="button" data-signal="news" aria-pressed="false">News</button>
      </div>
    </div>
    <div id="chart-forecast" class="chart" role="img" aria-label="Held-out MAPE per park, baseline against the signal"></div>
    <div class="notes">@@HELD_OUT_NOTES@@</div>
    <details><summary>Show the numbers</summary><div class="scroll"><table id="table-forecast"></table></div></details>
  </div>
</section>

<section id="lakehouse" aria-labelledby="lake-h">
  <h2 id="lake-h">The data and the lakehouse</h2>
  <p class="sub">A full scan of the GDELT news archive and a Recreation.gov booking history, built into two star schemas in
  Databricks. Landing Volume (00) → Bronze, Silver and Gold (01–03, 05, 07) → monthly star (09) → detail star (10) →
  eight queries (11) and the AI/BI dashboard (12 checks its datasets). A Databricks Job ran notebooks 00–05, 07 and 09–11
  as one run of 10 tasks on 2026-12-02, and every task succeeded
  (<a href="@@REPO_URL@@/blob/main/docs/job_runs/run_142632243777053_r0.md">run report</a>).</p>
  <div class="tiles" id="tiles"></div>
  <div class="card">
    <p class="chart-title">The 13 tables of the two stars in Unity Catalog</p>
    <p class="sub" style="margin:0">The monthly star holds the outcome at the grain the Park Service publishes; the detail
    star holds each reservation, news match and GKG file.</p>
    <div class="scroll"><table id="table-stars"></table></div>
    <details><summary>The grain ladder: each level adds up to the same total</summary><div class="scroll"><table id="table-ladder"></table></div></details>
  </div>
</section>

<section id="explore" aria-labelledby="explore-h">
  <h2 id="explore-h">Explore a park</h2>
  <div class="filter-row">
    <span class="label" id="park-filter-label">Park</span>
    <div class="filter" role="group" aria-labelledby="park-filter-label" id="park-filter"></div>
  </div>
  <div class="two">
    <div class="card" style="margin:8px 0">
      <div id="map" role="region" aria-label="Map of the five parks; pick a park with the buttons above or on the map"></div>
    </div>
    <div class="card" style="margin:8px 0" aria-live="polite">
      <h3 id="park-name"></h3>
      <dl class="facts" id="park-facts"></dl>
    </div>
  </div>

  <div class="card">
    <p class="chart-title" id="title-visits"></p>
    <p class="sub" style="margin:0">@@VISITS_NOTE@@</p>
    <div id="chart-visits" class="chart" role="img" aria-label="Monthly recreation visits of the selected park"></div>
    <details><summary>Show the numbers</summary><div class="scroll"><table id="table-visits"></table></div></details>
  </div>

  <div class="card">
    <p class="chart-title" id="title-rush"></p>
    <p class="sub" style="margin:0" id="rush-sub"></p>
    <div id="chart-rush" class="chart" role="img" aria-label="Share of timed camping reservations by order hour"></div>
    <div class="notes">@@RUSH_NOTES@@</div>
    <details><summary>Show the numbers</summary><div class="scroll"><table id="table-rush"></table></div></details>
  </div>

  <div class="card">
    <p class="chart-title" id="title-lead"></p>
    <p class="sub" style="margin:0">@@LEAD_INTRO@@</p>
    <div id="chart-lead" class="chart" role="img" aria-label="In-sample correlation by days before day 1"></div>
    <div class="notes">@@LEAD_NOTES@@</div>
    <details><summary>Show the numbers</summary><div class="scroll"><table id="table-lead"></table></div></details>
  </div>

  <div class="card">
    <p class="chart-title">Signal comparison (query Q07), all parks: r with deseasonalized visits</p>
    <div class="scroll"><table id="table-signals"></table></div>
    <div class="notes">@@Q07_NOTES@@</div>
  </div>
</section>

<section id="conclusions" aria-labelledby="concl-h">
  <h2 id="concl-h">Findings and conclusions</h2>
  <div class="card prose">@@CONCLUSIONS@@
    <h3 style="margin-top:16px">Limits</h3>
    @@LIMITS@@
  </div>
</section>
</main>

<footer>
  <div class="wrap">
    @@CREDITS@@
    <p>This page is built by <a href="@@REPO_URL@@/blob/main/src/demo_build.py"><code>src/demo_build.py</code></a> from
    files committed in the repository: the dashboard datasets as notebook <code>12_dashboard_check</code> ran them on
    Databricks (<a href="@@REPO_URL@@/tree/main/docs/star_runs/dashboard"><code>docs/star_runs/dashboard/</code></a>),
    and the text of the README. Charts: Plotly.js. Map: Leaflet, with tiles from OpenStreetMap.</p>
  </div>
</footer>

<script type="application/json" id="demo-data">@@DATA@@</script>
<script src="@@PLOTLY@@" integrity="@@PLOTLY_SRI@@" crossorigin="anonymous"></script>
<script src="@@LEAFLET_JS@@" integrity="@@LEAFLET_JS_SRI@@" crossorigin="anonymous"></script>
<script>
"use strict";
const D = JSON.parse(document.getElementById("demo-data").textContent);
const C = { ink: "#191919", ink2: "#666666", grid: "#e7e7e7", axis: "#c2c2c2", surface: "#ffffff",
            accent: "#257de0", base: "#8a8a8a", context: "#c2c2c2" };
const FONT = 'system-ui, -apple-system, "Segoe UI", sans-serif';
const CONFIG = { displayModeBar: false, responsive: true };
const PARK = Object.fromEntries(D.parks.map(p => [p.code, p]));
const fmt = n => n.toLocaleString("en-US");
const fixed2 = n => n.toFixed(2);
let park = D.default_park, signal = "bookings";

function axis(extra) {
  return Object.assign({ gridcolor: C.grid, linecolor: C.axis, showline: true, zeroline: false, ticks: "",
                         tickfont: { color: C.ink2, size: 12 }, title: { font: { color: C.ink2, size: 12.5 } },
                         automargin: true, fixedrange: true }, extra);
}
function layout(extra) {
  return Object.assign({ font: { family: FONT, size: 13, color: C.ink2 }, paper_bgcolor: C.surface,
                         plot_bgcolor: C.surface, margin: { l: 8, r: 16, t: 8, b: 8 }, showlegend: false,
                         hoverlabel: { bgcolor: C.surface, bordercolor: C.grid, font: { family: FONT, color: C.ink, size: 13 } },
                         hoverdistance: 30 }, extra);
}
function el(tag, text, cls) {
  const e = document.createElement(tag);
  if (text !== undefined && text !== null) e.textContent = text;
  if (cls) e.className = cls;
  return e;
}
function fillTable(id, header, body, numeric, selectedRow) {
  const t = document.getElementById(id);
  t.replaceChildren();
  const head = el("tr");
  header.forEach((h, i) => head.appendChild(el("th", h, numeric[i] ? "n" : "")));
  const thead = el("thead"); thead.appendChild(head); t.appendChild(thead);
  const tbody = el("tbody");
  body.forEach((r, j) => {
    const tr = el("tr", null, selectedRow === j ? "sel" : "");
    r.forEach((c, i) => tr.appendChild(el("td", c, numeric[i] ? "n" : "")));
    tbody.appendChild(tr);
  });
  t.appendChild(tbody);
}

// ---- the answer
const forecast = s => D.forecast.filter(f => f.signal === s).sort((a, b) => b.saved - a.saved);
document.getElementById("hero-figure").textContent = forecast("bookings").filter(f => f.lowered).length + " of 5";

const isNarrow = () => document.getElementById("chart-forecast").clientWidth < 560;
function drawForecast() {
  const narrow = isNarrow();  // a narrow screen: park codes, and the differences only in the hover and the table
  const f = forecast(signal), label = p => narrow ? p : PARK[p].short + " (" + p + ")";
  const ys = f.map(x => label(x.park));
  const connX = [], connY = [];
  f.forEach((x, i) => { connX.push(x.b, x.r, null); connY.push(ys[i], ys[i], null); });
  const name = signal === "bookings" ? "R, with camping bookings" : "R, with last month's news";
  const traces = [
    { x: connX, y: connY, mode: "lines", line: { color: C.context, width: 2 }, hoverinfo: "skip", showlegend: false },
    { x: f.map(x => x.b), y: ys, mode: "markers", name: "B, seasonal baseline", showlegend: true,
      marker: { size: 12, color: C.base, line: { color: C.surface, width: 2 } },
      hovertemplate: "<b>%{x:.2f}</b> MAPE<br>%{y}, baseline B<extra></extra>" },
    { x: f.map(x => x.r), y: ys, mode: "markers", name: name, showlegend: true,
      marker: { size: 12, color: C.accent, line: { color: C.surface, width: 2 } },
      hovertemplate: "<b>%{x:.2f}</b> MAPE<br>%{y}, " + name + "<extra></extra>" },
  ];
  const notes = f.map((x, i) => ({ x: Math.max(x.b, x.r), y: ys[i], xshift: 12, xanchor: "left", showarrow: false,
    text: x.saved > 0 ? fixed2(x.saved) + " lower" : x.saved < 0 ? fixed2(-x.saved) + " higher" : "equal",
    font: { color: C.ink, size: 12.5 } }));
  Plotly.react("chart-forecast", traces, layout({
    height: 300, showlegend: true, annotations: narrow ? [] : notes, margin: { l: 8, r: 16, t: narrow ? 56 : 36, b: 8 },
    legend: { orientation: "h", x: 0, y: narrow ? 1.3 : 1.18, font: { color: C.ink2, size: 12.5 } },
    xaxis: axis({ range: [0, 26], title: { text: narrow ? "held-out MAPE, %" : "MAPE over the 21 held-out months, %", font: { color: C.ink2, size: 12.5 } } }),
    yaxis: axis({ autorange: "reversed", showgrid: false, tickfont: { color: C.ink, size: 13 } }),
  }), CONFIG);
  const both = D.parks.map(p => {
    const b = D.forecast.find(x => x.park === p.code && x.signal === "bookings");
    const n = D.forecast.find(x => x.park === p.code && x.signal === "news");
    return [label(p.code), fixed2(b.b), fixed2(b.r), fixed2(b.saved), fixed2(n.r), fixed2(n.saved)];
  });
  fillTable("table-forecast", ["Park", "B", "R, bookings", "B − R", "R, news", "B − R"], both,
            [0, 1, 1, 1, 1, 1]);
}
document.querySelectorAll(".toggle button").forEach(b => b.addEventListener("click", () => {
  signal = b.dataset.signal;
  document.querySelectorAll(".toggle button").forEach(x => x.setAttribute("aria-pressed", String(x === b)));
  drawForecast();
}));

// ---- the lakehouse
const H = D.heft;
[[H.tb_decompressed.toFixed(2) + " TB", "of the GDELT news archive scanned, decompressed (" + H.tb_downloaded.toFixed(2) + " TB downloaded)"],
 [fmt(H.gkg_records), "GKG records read, in the " + fmt(H.gkg_files_ok) + " files that passed their MD5 check"],
 [fmt(H.news_matches), "park news matches kept, one row per record, URL and park"],
 [fmt(H.reservations), "reservations in fact_reservation, one row each, with a stay start date"],
 [fmt(H.park_days), "park-days in fact_park_day, between the transactions and the months"],
 [fmt(H.visits), "recreation visits, 5 parks × 132 months = 660 park-months"]].forEach(([v, l]) => {
  const t = el("div", null, "tile"); t.appendChild(el("div", v, "value")); t.appendChild(el("div", l, "label"));
  document.getElementById("tiles").appendChild(t);
});
fillTable("table-stars", ["Table", "Star", "Grain", "Rows"],
          D.tables.map(t => [t.table, t.star, t.grain, fmt(t.rows)]), [0, 0, 0, 1]);
fillTable("table-ladder", ["Measure", "All dates", "2015–2025, transactions", "Park × day", "Park × month"],
          D.ladder.map(r => [r.measure, fmt(r.all), fmt(r.tx), fmt(r.day), fmt(r.month)]), [0, 1, 1, 1, 1]);

// ---- explore a park
const filter = document.getElementById("park-filter");
D.parks.forEach(p => {
  const b = el("button", p.short); b.type = "button"; b.dataset.park = p.code;
  b.setAttribute("aria-pressed", String(p.code === park));
  b.addEventListener("click", () => selectPark(p.code));
  filter.appendChild(b);
});

const map = L.map("map", { scrollWheelZoom: false, zoomSnap: 0.25 });
L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", { maxZoom: 10,
  attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors' }).addTo(map);
const markers = {};
D.parks.forEach(p => {
  markers[p.code] = L.circleMarker([p.lat, p.lon], { radius: 9, color: C.surface, weight: 2, fillOpacity: 1,
                                                     fillColor: C.base })
    .bindTooltip(p.short, { permanent: true, direction: p.lon > -100 ? "left" : "right",
                            offset: [p.lon > -100 ? -10 : 10, 0], className: "park-label" })
    .on("click", () => selectPark(p.code)).addTo(map);
});
// Fit the five parks whenever the map's box changes size, also when it had no width at load
const fitParks = () => { map.invalidateSize(); map.fitBounds(D.parks.map(p => [p.lat, p.lon]), { padding: [40, 60] }); };
fitParks();
new ResizeObserver(fitParks).observe(document.getElementById("map"));

function facts(code) {
  const v = D.visits[code].reduce((s, m) => s + m[1], 0);
  const b = D.forecast.find(x => x.park === code && x.signal === "bookings");
  const n = D.forecast.find(x => x.park === code && x.signal === "news");
  const r = D.rush[code], s = D.signals[code];
  const word = x => x.saved > 0 ? fixed2(x.saved) + " lower" : fixed2(-x.saved) + " higher";
  return [
    ["Recreation visits, 2015–2025", fmt(v)],
    ["Held-out MAPE, B → R with bookings (test A2)", fixed2(b.b) + " → " + fixed2(b.r) + " (" + word(b) + ")"],
    ["Held-out MAPE, B → R with news", fixed2(n.b) + " → " + fixed2(n.r) + " (" + word(n) + ")"],
    ["In-sample r, day-1 book with deseasonalized visits (" + s.months + " months)", s.corr_bookings_day1.toFixed(3)],
    ["Busiest order hour of timed camping reservations", String(r.hour).padStart(2, "0") + ":00–" +
      String(r.hour).padStart(2, "0") + ":59 Pacific, " + r.hour_pct.toFixed(2) + "% of " + fmt(r.timed)],
  ];
}

function drawPark() {
  const p = PARK[park];
  document.getElementById("park-name").textContent = p.name + " (" + p.code + ")";
  const dl = document.getElementById("park-facts"); dl.replaceChildren();
  facts(park).forEach(([k, v]) => { dl.appendChild(el("dt", k)); const dd = el("dd"); dd.appendChild(el("strong", v)); dl.appendChild(dd); });
  D.parks.forEach(q => {
    markers[q.code].setStyle({ fillColor: q.code === park ? C.accent : C.base, radius: q.code === park ? 11 : 9 });
    if (q.code === park) markers[q.code].bringToFront();
  });
  filter.querySelectorAll("button").forEach(b => b.setAttribute("aria-pressed", String(b.dataset.park === park)));

  // monthly visits
  const v = D.visits[park];
  document.getElementById("title-visits").textContent = "Monthly recreation visits, " + p.short + ", 2015-01 to 2025-12";
  Plotly.react("chart-visits", [{ x: v.map(m => m[0] + "-01"), y: v.map(m => m[1]), mode: "lines",
    line: { color: C.accent, width: 2 }, fill: "tozeroy", fillcolor: "rgba(37,125,224,0.10)",
    hovertemplate: "<b>%{y:,}</b> visits<br>%{x|%Y-%m}<extra></extra>" }],
    layout({ height: 280, hovermode: "x",
      xaxis: axis({ type: "date", showgrid: false, showspikes: true, spikemode: "across", spikethickness: 1,
                    spikecolor: C.axis, spikedash: "solid", tickformat: "%Y" }),
      yaxis: axis({ tickformat: "~s", rangemode: "tozero", title: { text: "visits per month", font: { color: C.ink2, size: 12.5 } } }) }),
    CONFIG);
  fillTable("table-visits", ["Month", "Visits"], v.map(m => [m[0], fmt(m[1])]), [0, 1]);

  // release rush
  const h = D.hours[park], r = D.rush[park];
  document.getElementById("title-rush").textContent =
    "Share of " + p.short + "'s timed camping reservations by order hour, Pacific time";
  document.getElementById("rush-sub").textContent = "The busiest hour of the month: day " + r.cell_day + ", " +
    String(r.cell_hour).padStart(2, "0") + ":00–" + String(r.cell_hour).padStart(2, "0") + ":59, with " +
    r.cell_pct.toFixed(2) + "% of all " + fmt(r.timed) + ". Median lead time " + r.median_busiest +
    " days for orders in the busiest hour of the day, " + r.median_other + " days in the other hours.";
  const hrs = h.map((_, i) => String(i).padStart(2, "0"));
  const top = h.reduce((m, x, i) => x[0] > h[m][0] ? i : m, 0);
  Plotly.react("chart-rush", [{ type: "bar", x: hrs, y: h.map(x => x[0]), customdata: h.map(x => x[1]),
    marker: { color: C.accent }, hovertemplate: "<b>%{y:.2f}%</b><br>%{x}:00–%{x}:59 Pacific, %{customdata:,} reservations<extra></extra>" }],
    layout({ height: 280, bargap: 0.35, barcornerradius: 4,
      annotations: [{ x: hrs[top], y: h[top][0], yshift: 4, yanchor: "bottom", showarrow: false,
                      text: h[top][0].toFixed(2) + "% at " + hrs[top] + ":00", font: { color: C.ink, size: 12.5 } }],
      xaxis: axis({ type: "category", showgrid: false, tickvals: hrs.filter((_, i) => i % 3 === 0),
                    title: { text: "order hour, Pacific time", font: { color: C.ink2, size: 12.5 } } }),
      yaxis: axis({ ticksuffix: "%", rangemode: "tozero", range: [0, Math.max(...h.map(x => x[0])) * 1.15] }) }),
    CONFIG);
  fillTable("table-rush", ["Hour, Pacific", "Share", "Reservations"],
            h.map((x, i) => [hrs[i] + ":00–" + hrs[i] + ":59", x[0].toFixed(2) + "%", fmt(x[1])]), [0, 1, 1], top);

  // in-sample lead times
  document.getElementById("title-lead").textContent =
    "In-sample r of the camping book N days before day 1 with deseasonalized visits, " + p.short + " against the other parks";
  const others = D.parks.filter(q => q.code !== park);
  const traces = others.map((q, i) => ({ x: D.lead[q.code].map(x => x[0]), y: D.lead[q.code].map(x => x[1]),
    mode: "lines", name: i === 0 ? "Other parks" : q.short, legendgroup: "other", showlegend: i === 0,
    line: { color: C.context, width: 1.5 }, hovertemplate: q.short + " %{y:.3f}<extra></extra>" }));
  const L0 = D.lead[park];
  traces.push({ x: L0.map(x => x[0]), y: L0.map(x => x[1]), mode: "lines+markers", name: p.short, showlegend: true,
    line: { color: C.accent, width: 2 }, marker: { size: 9, color: C.accent, line: { color: C.surface, width: 2 } },
    hovertemplate: "<b>" + p.short + " %{y:.3f}</b><extra></extra>" });
  Plotly.react("chart-lead", traces, layout({ height: 300, hovermode: "x unified", showlegend: true,
    margin: { l: 8, r: 16, t: 36, b: 8 }, legend: { orientation: "h", x: 0, y: 1.18, font: { color: C.ink2, size: 12.5 } },
    xaxis: axis({ tickvals: [0, 30, 60, 90, 120, 150], showgrid: false,
                  title: { text: "days before day 1 of the month", font: { color: C.ink2, size: 12.5 } } }),
    yaxis: axis({ zeroline: true, zerolinecolor: C.axis, title: { text: "r", font: { color: C.ink2, size: 12.5 } } }) }),
    CONFIG);
  fillTable("table-lead", ["Days before day 1", "Share of the day-1 book", "Months", "r, " + p.short],
            L0.map(x => [String(x[0]), x[2].toFixed(3), String(x[3]), x[1].toFixed(3)]), [1, 1, 1, 1]);

  fillTable("table-signals", ["Park", "Months", "Day-1 book", "News, month before", "Search, month before",
                              "R², bookings", "R² added by news"],
            D.parks.map(q => { const s = D.signals[q.code];
              return [q.short, String(s.months), s.corr_bookings_day1.toFixed(3), s.corr_news_prev_month.toFixed(3),
                      s.corr_search_prev_month.toFixed(3), s.r2_bookings.toFixed(3), s.r2_added_by_news.toFixed(3)]; }),
            [0, 1, 1, 1, 1, 1, 1], D.parks.findIndex(q => q.code === park));
}

function selectPark(code) { park = code; drawPark(); }
let wasNarrow = null;  // redraw the answer chart when the screen crosses the narrow width
new ResizeObserver(() => { const n = isNarrow(); if (wasNarrow !== null && n !== wasNarrow) drawForecast(); wasNarrow = n; })
  .observe(document.getElementById("chart-forecast"));

drawForecast();
drawPark();
</script>
</body>
</html>
"""


def build() -> str:
    data = page_data()
    check_data(data)
    page = TEMPLATE
    for key, value in texts().items():
        page = page.replace(f"@@{key}@@", value)
    for key, (url, sri) in {"PLOTLY": PLOTLY, "LEAFLET_JS": LEAFLET_JS, "LEAFLET_CSS": LEAFLET_CSS}.items():
        page = page.replace(f"@@{key}_SRI@@", sri).replace(f"@@{key}@@", url)
    page = page.replace("@@REPO_URL@@", REPO_URL)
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
