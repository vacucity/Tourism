"""Build the AI/BI dashboard file databricks/dashboard/nps_tourism.lvdash.json from its sources.

The dashboard has four pages (the answer; in-sample signals; the 07:00 release rush; the lakehouse, its scale and
grain) and ten datasets: the seven SQL files of databricks/dashboard/datasets/ and three query files of
databricks/queries/ (q02, q03, q07), reused as 11_queries runs them. Nine datasets read the star of 09_star_schema and
10_detail_star; forecast_tests reads the held-out results that the run-once tests 06_forecast_test and 08_news_test
wrote (a2_forecast_summary, news_forecast_summary). Pages and widgets are data in this file. Each widget helper takes its
widgetType, spec version and query form (disaggregated or not) from a widget of an official example dashboard, named
in its docstring:
  NYC      the bundle example nyc_taxi_trip_analysis.lvdash.json (github.com/databricks/bundle-examples)
  LAKEFLOW "LakeFlow System Tables Dashboard v0.1.lvdash.json" (github.com/databricks/tmm, System-Tables-Demo/Lakeflow)
  GENIE    "Genie Usage Dashboard.lvdash.json" (same repository, System-Tables-Demo/Genie-Observability)
  DBDEMOS  the AI/BI demos customer-support.lvdash.json and supply-chain.lvdash.json
           (github.com/databricks-demos/dbdemos-notebooks, aibi/)
In those examples, colour mappings appear only on bar charts and frame descriptions on bar charts, counters, tables
and filters; here both are also set on the line and scatter charts.

The output is deterministic (keys sorted, indent 2, "\\n" line ends), so the committed file can be compared byte for
byte with a fresh build. Standard library only: CI and notebook 12_dashboard_check import it with no package
installed.

    python src/dashboard_build.py           # write databricks/dashboard/nps_tourism.lvdash.json
    python src/dashboard_build.py --check   # exit 1 if the committed file differs from a fresh build

Rules that need sqlglot (each dataset's output columns are the columns declared here, tables are star tables, and
so on) are in tests/check_dashboard.py.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from datetime import date
from pathlib import Path
from typing import NamedTuple

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "databricks" / "dashboard" / "nps_tourism.lvdash.json"
DASHBOARD_KEY = "nps_tourism"  # the MD5 of it names the filter queries (also the planned bundle resource key)
GRID_COLUMNS = 6               # a canvas page without layoutVersion has 6 columns (NYC, LAKEFLOW)
# True: each dataset is its file text as 11_queries runs it, comments included. False: the same text without its
# comments, in case the dataset editor splits a query at a ";" inside a "--" comment (q02, q03 and q07 have some).
KEEP_SQL_COMMENTS = True
MAX_PAGES, MAX_DATASETS, MAX_WIDGETS_PER_PAGE = 15, 100, 100  # limits of an AI/BI dashboard

# Copied from databricks/notebooks/11_queries.py (lines 88-92): result columns that would hold the value of one
# reservation or news match. No dataset may return one.
ROW_LEVEL_COLUMNS = {
    "reservation_key", "start_date_key", "order_date_key", "order_time_key", "lead_days", "is_otb",
    "number_of_people", "total_paid", "product_id", "inventory_type", "use_type",
    "ordered_at", "ordered_date_utc", "start_date", "end_date", "record_id", "url",
}

PARK_COLOURS = {"GRCA": "#077A9D", "GRSM": "#00A972", "YELL": "#FFAB00", "YOSE": "#FF3621", "ZION": "#AB4057"}
# The two signals of the held-out chart: two more colours of the NYC 2c147a61 mark.colors list, neither a park colour
SIGNAL_COLOURS = {"bookings": "#8BCAE7", "news": "#919191"}
# The bars of the held-out chart: parks from the largest to the smallest error saved by bookings, news next to them
HELD_OUT_PARKS = ["ZION", "GRCA", "YOSE", "GRSM", "YELL"]
HELD_OUT_BARS = [f"{p} {s}" for p in HELD_OUT_PARKS for s in SIGNAL_COLOURS]
EVENT_COLOUR = "#919191"  # the vertical event lines on the time charts (NYC 2c147a61 mark.colors)
DATE_VALUE = re.compile(r"\d{4}-\d{2}-\d{2}T00:00:00\.000")


class Dataset(NamedTuple):
    name: str             # name and display name in the dashboard; also the CSV name of notebook 12
    path: str             # source file, relative to the repository root
    columns: tuple        # output columns, in order (tests/check_dashboard.py compares them with the SQL)
    rows: tuple           # (fewest, most) rows of the result
    park_filter: bool     # bound to the Park filter of page 3


DATASETS = (
    Dataset("heft", "databricks/dashboard/datasets/d01_heft.sql",
            ("reservations", "news_matches", "gkg_files", "gkg_files_ok", "gkg_records", "tb_downloaded",
             "tb_decompressed", "park_days", "visits"), (1, 1), False),
    Dataset("star_tables", "databricks/dashboard/datasets/d02_star_tables.sql",
            ("sort_order", "star", "table_name", "grain", "row_count"), (13, 13), False),
    Dataset("grain_ladder", "databricks/dashboard/datasets/d03_grain_ladder.sql",
            ("sort_order", "measure", "transaction_all_dates", "transaction_2015_2025", "day_level_2015_2025",
             "month_level_2015_2025"), (3, 3), False),
    Dataset("site_nights_daily", "databricks/dashboard/datasets/d04_site_nights_daily.sql",
            ("park_code", "date_key", "calendar_date", "camping_site_nights"), (9130, 9130), False),
    Dataset("park_month", "databricks/dashboard/datasets/d05_park_month.sql",
            ("park_code", "month_key", "month_start", "visitors"), (660, 660), False),
    Dataset("hour_of_day_pt", "databricks/dashboard/datasets/d06_hour_of_day_pt.sql",
            ("park_code", "hour_pt", "hour_label", "reservations", "pct_of_park"), (5, 120), True),
    Dataset("q02_otb_lead_times", "databricks/queries/q02_otb_lead_times.sql",
            ("park_code", "days_before_day1", "share_of_day1_book", "months", "corr_raw", "corr_vs_usual_month",
             "months_vs_last_year", "corr_vs_last_year"), (30, 30), False),
    Dataset("q03_release_rush", "databricks/queries/q03_release_rush.sql",
            ("park_code", "timed_camping_reservations", "busiest_hour_pt", "busiest_hour_pct",
             "busiest_cell_day_of_month", "busiest_cell_hour_pt", "busiest_cell_pct", "busiest_cell_first_15min_pct",
             "second_cell_pct", "median_lead_days_busiest_hour", "median_lead_days_other_hours"), (5, 5), True),
    Dataset("q07_signal_comparison", "databricks/queries/q07_signal_comparison.sql",
            ("park_code", "months", "corr_bookings_day1", "corr_news_prev_month", "corr_search_prev_month",
             "corr_site_nights_same_month", "corr_news_same_month", "r2_bookings", "r2_added_by_news"), (5, 5), False),
    # Last, so that the planted faults that pick a dataset by position still pick the same one
    Dataset("forecast_tests", "databricks/dashboard/datasets/d07_forecast_tests.sql",
            ("park_code", "signal", "bar_label", "held_out_months", "mape_b", "mape_r", "mape_reduction",
             "res_lowered", "news_lowered", "months_r_lower"), (10, 10), False),
)
BY_NAME = {d.name: d for d in DATASETS}


# ---------------------------------------------------------------- SQL text

def code_only(text: str) -> str:
    """The SQL text without its -- and /* */ comments; quotes are respected (code_only of 11_queries)."""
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
            if end < 0:
                raise ValueError("a /* comment is not closed")
            i = end + 1
            out.append(" ")
        else:
            out.append(ch)
        i += 1
    return "".join(out)


def without_comments(text: str) -> str:
    """code_only() with trailing spaces removed and the lines left empty dropped."""
    lines = [line.rstrip() for line in code_only(text).split("\n")]
    return "\n".join(line for line in lines if line.strip())


def dataset_text(dataset: Dataset, root: Path = ROOT) -> str:
    """The query of a dataset: its file normalized as 11_queries does (line 159: strip, then no trailing ";")."""
    text = (root / dataset.path).read_text(encoding="utf-8").strip().rstrip(";").rstrip()
    return text if KEEP_SQL_COMMENTS else without_comments(text)


# ---------------------------------------------------------------- names

def md5_hex(text: str) -> str:
    return hashlib.md5(text.encode("utf-8"), usedforsecurity=False).hexdigest()


def filter_query_name(dataset: str, field: str) -> str:
    """The form of NYC c4e14639 (dashboards/<32 hex>/datasets/<32 hex>_<field>), with the MD5 of fixed text in
    place of the workspace ids, so the file holds no id and stays the same on every build."""
    return f"dashboards/{md5_hex(DASHBOARD_KEY)}/datasets/{md5_hex(dataset)}_{field}"


# ---------------------------------------------------------------- widget shapes

def at(x: int, y: int, width: int, height: int) -> dict:
    return {"x": x, "y": y, "width": width, "height": height}


def frame(title: str, description: str = "") -> dict:
    out = {"showTitle": True, "title": title}
    if description:
        out.update(showDescription=True, description=description)
    return out


def main_query(dataset: str, fields: list, disaggregated: bool) -> list:
    return [{"name": "main_query",
             "query": {"datasetName": dataset, "disaggregated": disaggregated,
                       "fields": [{"expression": e, "name": n} for n, e in fields]}}]


def column(name: str) -> tuple:
    return name, f"`{name}`"


def summed(name: str) -> tuple:
    return f"sum({name})", f"SUM(`{name}`)"


def colour_by(field: str, display_name: str, colours: dict) -> dict:
    """Colour by the values of a field, each value its fixed colour (mappings as in LAKEFLOW 9a043919)."""
    return {"displayName": display_name, "fieldName": field,
            "scale": {"type": "categorical",
                      "mappings": [{"value": v, "color": c} for v, c in sorted(colours.items())]}}


def park_colour() -> dict:
    """Colour by park, the same colour for a park on every chart."""
    return colour_by("park_code", "Park", PARK_COLOURS)


# (widgetType, spec version, disaggregated) of the helpers below, each taken from an official example
SHAPES = {("counter", 2, False), ("line", 3, False), ("scatter", 3, True), ("bar", 3, False), ("table", 1, True),
          ("filter-multi-select", 2, False)}

COUNT_FORMAT = {"abbreviation": "none", "decimalPlaces": {"places": 0, "type": "max"}, "type": "number-plain"}
AXIS_FORMAT = {"abbreviation": "compact", "decimalPlaces": {"places": 2, "type": "max"}, "type": "number-plain"}
R_FORMAT = {"abbreviation": "none", "decimalPlaces": {"places": 3, "type": "max"}, "type": "number-plain"}
TB_FORMAT = {"abbreviation": "none", "decimalPlaces": {"places": 2, "type": "exact"}, "type": "number-plain"}


def text_box(name: str, pos: dict, lines: list) -> dict:
    """Markdown text (LAKEFLOW abd1e7a4): one string per line, each ending in a newline."""
    return {"position": pos, "widget": {"name": name, "multilineTextboxSpec": {"lines": [f"{s}\n" for s in lines]}}}


def counter(name: str, pos: dict, dataset: str, field: str, title: str, description: str, fmt: dict) -> dict:
    """Counter v2 (NYC 8a537060), the value summed over the dataset's rows (heft has one row; forecast_tests has
    10, with res_lowered and news_lowered 0 or 1 per row)."""
    value = summed(field)
    return {"position": pos, "widget": {
        "name": name,
        "queries": main_query(dataset, [value], False),
        "spec": {"encodings": {"value": {"displayName": title, "fieldName": value[0], "format": fmt}},
                 "frame": frame(title, description), "version": 2, "widgetType": "counter"}}}


def vertical_line(day: str, label: str) -> dict:
    """A labelled vertical line at a day of a temporal x (DBDEMOS customer-support a_line_res and supply-chain
    hero_onhand, both line v3; hero_onhand also colours its series, with a plain hex colour for the line). A day
    that is not a calendar date stops the build."""
    date.fromisoformat(day)
    return {"type": "vertical-line",
            "encodings": {"x": {"dataValue": f"{day}T00:00:00.000", "dataType": "DATETIME"},
                          "label": {"value": label}, "color": {"value": EVENT_COLOUR}}}


def line(name: str, pos: dict, dataset: str, x: tuple, x_title: str, y: str, y_title: str,
         title: str, description: str, events: list = ()) -> dict:
    """Line v3 (LAKEFLOW 207659f0): x truncated to a period (temporal), y summed, one line per park; events are
    (day, label) pairs drawn as vertical lines."""
    y_field = summed(y)
    spec = {"encodings": {"x": {"displayName": x_title, "fieldName": x[0], "scale": {"type": "temporal"}},
                          "y": {"displayName": y_title, "fieldName": y_field[0], "format": AXIS_FORMAT,
                                "scale": {"type": "quantitative"}},
                          "color": park_colour()},
            "frame": frame(title, description), "version": 3, "widgetType": "line"}
    if events:
        spec["annotations"] = [vertical_line(day, label) for day, label in events]
    return {"position": pos, "widget": {
        "name": name, "queries": main_query(dataset, [column("park_code"), x, y_field], False), "spec": spec}}


def scatter(name: str, pos: dict, dataset: str, x: str, x_title: str, y: str, y_title: str,
            title: str, description: str) -> dict:
    """Scatter v3 (NYC 35a5a364): one point per row (disaggregated), coloured by park."""
    return {"position": pos, "widget": {
        "name": name,
        "queries": main_query(dataset, [column("park_code"), column(x), column(y)], True),
        "spec": {"encodings": {"x": {"axis": {"title": x_title}, "displayName": x, "fieldName": x,
                                     "scale": {"type": "quantitative"}},
                               "y": {"axis": {"title": y_title}, "displayName": y, "fieldName": y,
                                     "scale": {"type": "quantitative"}},
                               "color": park_colour()},
                 "frame": frame(title, description), "version": 3, "widgetType": "scatter"}}}


def stacked_bar(name: str, pos: dict, dataset: str, x: str, x_title: str, x_order: list, y: str, y_title: str,
                title: str, description: str, colour: dict | None = None, labels: bool = False,
                y_format: dict = AXIS_FORMAT) -> dict:
    """Bar v3 stacked by a colour field, by park unless colour is given (LAKEFLOW 9a043919), x categorical in a
    fixed order (GENIE spending_percentiles_chart: "sort": {"by": "custom-order", ...}). labels=True shows each
    bar's value (GENIE daily_unique_users_chart, also a stacked bar v3: "label": {"show": true}) in y_format. The
    query has the colour field, x and y, each once (the colour field may be x itself)."""
    colour = colour or park_colour()
    y_field = summed(y)
    fields = []
    for f in [column(colour["fieldName"]), column(x), y_field]:
        if f[0] not in [n for n, _ in fields]:
            fields.append(f)
    encodings = {"x": {"axis": {"title": x_title}, "displayName": x_title, "fieldName": x,
                       "scale": {"type": "categorical", "sort": {"by": "custom-order", "orderedValues": x_order}}},
                 "y": {"axis": {"title": y_title}, "displayName": y_title, "fieldName": y_field[0],
                       "format": y_format, "scale": {"type": "quantitative"}},
                 "color": colour}
    if labels:
        encodings["label"] = {"show": True}
    return {"position": pos, "widget": {
        "name": name,
        "queries": main_query(dataset, fields, False),
        "spec": {"encodings": encodings, "frame": frame(title, description), "mark": {"layout": "stack"},
                 "version": 3, "widgetType": "bar"}}}


# Column kinds of a table: (type, displayAs, alignContent, numberFormat)
KINDS = {
    "text": ("string", "string", "left", None),
    "int": ("integer", "number", "right", "0"),
    "count": ("integer", "number", "right", "0,0"),
    "r": ("float", "number", "right", "0.000"),
    "pct": ("float", "number", "right", "0.00"),
    "days": ("float", "number", "right", "0.0"),
}


def table_column(field: str, title: str, kind: str, order: int, visible: bool) -> dict:
    """One column of table v1, every key of NYC c532be56."""
    type_, display_as, align, number_format = KINDS[kind]
    out = {"alignContent": align, "allowHTML": False, "allowSearch": False, "booleanValues": ["false", "true"],
           "displayAs": display_as, "highlightLinks": False, "imageHeight": "", "imageTitleTemplate": "{{ @ }}",
           "imageUrlTemplate": "{{ @ }}", "imageWidth": "", "linkOpenInNewTab": True,
           "linkTextTemplate": "{{ @ }}", "linkTitleTemplate": "{{ @ }}", "linkUrlTemplate": "{{ @ }}",
           "order": order, "preserveWhitespace": False, "title": title, "type": type_, "useMonospaceFont": False}
    if number_format:
        out["numberFormat"] = number_format
    if visible:
        out.update(displayName=field, fieldName=field, visible=True)
    else:
        out["name"] = field
    return out


def table(name: str, pos: dict, dataset: str, columns: list, title: str, description: str,
          hidden: list = ()) -> dict:
    """Table v1 (NYC c532be56): the shown columns as fields, one row per dataset row; the dataset's other
    columns listed as invisible columns, as in the example."""
    shown = [table_column(f, t, k, 100000 + i, True) for i, (f, t, k) in enumerate(columns)]
    invisible = [table_column(f, t, k, 100000 + i, False) for i, (f, t, k) in enumerate(hidden)]
    return {"position": pos, "widget": {
        "name": name,
        "queries": main_query(dataset, [column(f) for f, _, _ in columns], True),
        "spec": {"allowHTMLByDefault": False, "condensed": True, "encodings": {"columns": shown},
                 "frame": frame(title, description), "invisibleColumns": invisible, "itemsPerPage": 25,
                 "paginationSize": "default", "version": 1, "widgetType": "table", "withRowNumber": False}}}


def park_filter(name: str, pos: dict, datasets: list, title: str) -> dict:
    """Multi-select filter v2 on park_code over several datasets (NYC c4e14639): one query per dataset and one
    encodings field per query."""
    queries, fields = [], []
    for dataset in datasets:
        query_name = filter_query_name(dataset, "park_code")
        queries.append({"name": query_name, "query": {
            "datasetName": dataset, "disaggregated": False,
            "fields": [{"expression": "`park_code`", "name": "park_code"},
                       {"expression": "COUNT_IF(`associative_filter_predicate_group`)",
                        "name": "park_code_associativity"}]}})
        fields.append({"displayName": "park_code", "fieldName": "park_code", "queryName": query_name})
    return {"position": pos, "widget": {
        "name": name, "queries": queries,
        "spec": {"encodings": {"fields": fields}, "frame": frame(title), "version": 2,
                 "widgetType": "filter-multi-select"}}}


# ---------------------------------------------------------------- texts (wording rules of the project docs)

GROSS = "Counts of reservations are gross: the RIDB files have no cancellation status."  # docs/queries.md 43
IN_SAMPLE = "This is in-sample and descriptive; A2 is the held-out test."                 # docs/queries.md 123
SMALL_R = ("For 110 independent months, |r| below about 0.19 cannot be told from 0 (about 0.30 for 43).")  # 107
FLOOD = ("YELL's 43 months include the June 2022 flood closure, and gross counts keep the bookings that the closure "
         "cancelled; its correlations from 30 days on are negative.")                     # docs/queries.md 113-115
NOT_CAUSES = "These are correlations, not causes."                                         # docs/queries.md 359
ORDER_TIMES = ("Order times exist in the FY2018-FY2025 files only, and YELL has camping stays from FY2021 on.")  # 160-161
CONCENTRATION = ("The data show the concentration, not its cause: release rules are not in the warehouse.")    # 160
SITE_NIGHTS = ("Site-nights count Recreation.gov reservations only, and the warehouse has no campsite capacity.")
AFTER_MONTH = ("search_index is scaled within each park, so it is compared within a park only. Site-nights and "
               "same-month news are known only after the month and are there for contrast.")  # docs/queries.md 313-314
NEWS_MEASURE = ("News here is the URL-rule count, which is below the precision bar (Q06); a noisy measure pulls "
                "correlations toward 0.")                                                 # docs/queries.md 309-310
YELL_NEWS = ("In YELL, last month's news adds 0.179 of R² through a negative correlation (-0.417) over 43 months "
             "that include the June 2022 flood; without the five flood months news adds 0.010 "
             "(check_queries.py extras).")                                                # docs/queries.md 306-308
CITATION = ("Data sources: news data from the GDELT Project (https://www.gdeltproject.org/). Reservation data from "
            "the Recreation Information Database (RIDB), Recreation.gov. Search interest from Google Trends "
            "(https://www.google.com/trends).")                                           # README.md Acknowledgments

TITLE_LINES = [
    "# National Park demand signals",
    "",
    "Do reservation activity and news coverage help explain or anticipate monthly visits to Yellowstone (YELL), "
    "Yosemite (YOSE), Grand Canyon (GRCA), Zion (ZION) and Great Smoky Mountains (GRSM)? 5 parks x 132 months "
    "(2015-01 to 2025-12) = 660 park-months, from a star schema in Databricks.",
    "",
    # README.md title block (the answer); docs/week8/a2_part2_result.md 11-20; docs/week8/news_test_result.md 11-20
    "**Answer.** Held out over 21 months (2024-01 to 2025-09), camping reservations on the books at day 1 lowered "
    "the forecast error in 3 of 5 parks, the minimum the proposal set; news coverage of the month before lowered it "
    "in 2 of 5, a descriptive result.",
]
FOOTER_LINES = [CITATION]  # at the foot of every page

# The held-out chart (docs/week8/a2_part2_result.md 3, 7-20, 32, 38-60; news_test_result.md 3, 7-27, 39, 45-47)
HELD_OUT_READ = [
    "### How to read",
    "",
    "- Each bar is B's MAPE minus R's over the 21 held-out months, both rounded to 2 decimals as the pass rules "
    "compare them. Above 0, the signal lowered the error.",
    "- B is the seasonal baseline. R multiplies B by exp(delta x d): d is the signal minus its usual level for the "
    "calendar month, and delta is fitted once on the training months.",
    "- Both tests were pre-registered and ran once. The news result is descriptive (2 of 5 parks, 3 needed) and is "
    "marked below the 0.90 precision bar.",
    "- YELL's reservation effect is fitted on its 22 complete training months, 2022-03 to 2023-12; 5 of them are the "
    "flood months 2022-06 to 2022-10.",
]

# The checked bullets of the conclusion, word for word, the held-out test first; each with a lead-in
CONCLUSION_LINES = [
    "## Conclusion",
    "",
    "- **Anticipate.** Held out (21 months, 2024-01 to 2025-09, test A2), bookings lowered the forecast error (MAPE) "
    "in GRCA (16.39 to 15.89), YOSE (8.19 to 8.06) and ZION (12.40 to 10.12): 3 of 5 parks, the minimum the proposal "
    "set. They raised it in GRSM (12.39 to 13.09) and YELL (16.97 to 21.93). YOSE's margin (0.13) can be reversed by "
    "one left-out month, and GRCA's comes from 2025-07 to 2025-09. Of GRCA, YOSE and ZION, only ZION has a "
    "reservation effect (fitted on the training months) more than twice its standard error.",
    "- **Explain.** In-sample, camping bookings on the books at day 1 move with deseasonalized visits in ZION "
    "(r = 0.489) and GRSM (0.480), weakly in GRCA (0.226); YOSE (0.150) and YELL (0.066) are below the size that can "
    "be told from 0.",
    "- **News.** Last month's news adds 0.000 to 0.015 of R², except in YELL (0.179), where it comes from a negative "
    "correlation (-0.417) over 43 months that include the June 2022 flood; without the five flood months news adds "
    "0.010. The news forecast test is descriptive (2 of 5 parks, 3 needed), and the URL rule is below the 0.90 "
    "precision bar.",
    "- **Release rush.** 29.60% of Yosemite's timed camping reservations (FY2018-FY2025) were made in one hour of the "
    "month: the 15th, 07:00-07:59 Pacific.",
    "- **Caveats.** These are correlations, not causes. Reservation counts are gross. Fiscal years run October to "
    "September.",
]

# Page 2 (docs/queries.md 94-96: the sample of Q02; 288: Q07 uses the same sample; 123; 359)
IN_SAMPLE_LINES = [
    "## In-sample: bookings, news and visits",
    "",
    "Correlations with visits once seasonality is removed, over the complete months without the 2020-03..2020-12 "
    "closure window that A2 left out: 110 months per park, 43 for YELL (2022-03..2025-09). " + IN_SAMPLE + " "
    + NOT_CAUSES,
]
Q02_READ = [
    "### How to read",
    "",
    "- Each point is one park at one cut-off: r between the camping reservations on the books N days before day 1 "
    "of a month and that month's visits, both taken against the park's usual value for the calendar month.",
    "- " + SMALL_R,
    "- " + FLOOD,
]
Q07_NOTES = ["### Notes on Q07", "", "- " + AFTER_MONTH, "- " + NEWS_MEASURE, "- " + YELL_NEWS]

# Page 3
RUSH_LINES = [
    "## The 07:00 release rush",
    "",
    "When in the day were timed camping reservations made, in Pacific time? Pick parks in the filter to see them "
    "alone.",
]
HOUR_READ = ["### How to read", "", "- " + ORDER_TIMES, "- " + GROSS, "- " + CONCENTRATION]

# Page 4: README.md Architecture (the pipeline diagram); docs/pipeline.md Databricks lakehouse (notebooks 10-12)
# and GDELT scan; docs/star_schema.md 411-416 (fact_news_match, fact_gkg_file); README.md Week 8 tests (URL-rule
# precision)
PIPELINE_LINES = [
    "## Lakehouse: scale and grain",
    "",
    "**Pipeline.** Landing Volume (00) → Bronze, Silver and Gold (01-03, 05, 07) → star schema (09: 2 dimensions, "
    "4 facts) → detail star (10: 3 dimensions, 4 facts) → queries (11) and this dashboard (12 checks its datasets). "
    "The run-once forecast tests (06, 08) read Gold and wrote the held-out results on page 1.",
    "",
    "**GDELT.** The GKG archive, files listed 2015-02-18 to 2026-11-08, was scanned in full on one laptop. Databricks "
    "holds one audit row per file, with its record count (fact_gkg_file), and one row per GKG record, URL and park "
    "it names (fact_news_match). The news signal counts only the matches that pass the URL rule, whose precision "
    "(P = 0.5022) is below the 0.90 bar.",
]
NIGHTS_NOTES = [
    "### Notes on site-nights",
    "",
    "- FY2021-FY2025: all five parks have camping. " + SITE_NIGHTS,
    "- " + GROSS + " YELL's peak (2022-06-17) falls in the June 2022 flood closure: gross counts keep the bookings "
    "that the closure cancelled.",
]

HOURS = [f"{h:02d}" for h in range(24)]


# ---------------------------------------------------------------- pages

def pages() -> list:
    """The four pages, the answer first: (name, display name, widgets). Positions are x, y, width, height on 6
    columns. Each page opens with a header text and ends with the data sources; chart descriptions are one line,
    and the caveats are in a card beside the chart or in notes under it. The Park filter is on page 3, bound to the
    datasets marked park_filter."""
    filtered = [d.name for d in DATASETS if d.park_filter]
    return [
        ("p1_answer", "1 Answer", [
            text_box("t_title", at(0, 0, 6, 4), TITLE_LINES),
            counter("c_heldout_res", at(0, 4, 3, 3), "forecast_tests", "res_lowered",
                    "Parks of 5 where reservations lowered the held-out error (3 needed)",
                    "Test A2, 21 held-out months, 2024-01 to 2025-09.", COUNT_FORMAT),
            counter("c_heldout_news", at(3, 4, 3, 3), "forecast_tests", "news_lowered",
                    "Parks of 5 where last month's news lowered the held-out error (3 needed)",
                    "News test, the same months; descriptive.", COUNT_FORMAT),
            stacked_bar("b_heldout", at(0, 7, 4, 8), "forecast_tests", "bar_label", "Park and signal", HELD_OUT_BARS,
                        "mape_reduction", "MAPE points saved (B minus R)",
                        "Held out, 2024-01 to 2025-09: forecast error saved by each signal (MAPE points; above 0 = "
                        "lower error)",
                        "Bookings: test A2. News: the news test.",
                        colour=colour_by("signal", "Signal", SIGNAL_COLOURS), labels=True),
            text_box("t_heldout_read", at(4, 7, 2, 8), HELD_OUT_READ),
            text_box("t_concl", at(0, 15, 6, 8), CONCLUSION_LINES),
            text_box("t_foot1", at(0, 23, 6, 2), FOOTER_LINES),
        ]),
        ("p2_in_sample", "2 In-sample: bookings, news and visits", [
            text_box("t_p2", at(0, 0, 6, 2), IN_SAMPLE_LINES),
            line("l_visits", at(0, 2, 6, 6), "park_month",
                 ("monthly(month_start)", 'DATE_TRUNC("MONTH", `month_start`)'), "Month",
                 "visitors", "Recreation visits", "NPS recreation visits per month, 2015-2025",
                 "NPS recreation visits, calendar months.",
                 events=[("2020-03-01", "2020-03 to 2020-12: closure window, left out of A2"),
                         ("2024-01-01", "2024-01: A2's held-out months start")]),
            scatter("s_q02", at(0, 8, 4, 7), "q02_otb_lead_times",
                    "days_before_day1", "Days before day 1 of the stay month",
                    "corr_vs_usual_month", "r, deseasonalized",
                    "In-sample: ZION and GRSM bookings move with deseasonalized visits at all six cut-offs, day 1 to "
                    "150 days before (r 0.285 to 0.510)",
                    "Q02: bookings on the books vs visits, by days before day 1."),
            text_box("t_q02_read", at(4, 8, 2, 7), Q02_READ),
            stacked_bar("b_r_book", at(0, 15, 3, 6), "q07_signal_comparison", "park_code", "Park", HELD_OUT_PARKS,
                        "corr_bookings_day1", "r", "r: camping bookings on the books at day 1 vs deseasonalized "
                        "visits (Q07)", SMALL_R, labels=True, y_format=R_FORMAT),
            stacked_bar("b_r_news", at(3, 15, 3, 6), "q07_signal_comparison", "park_code", "Park", HELD_OUT_PARKS,
                        "corr_news_prev_month", "r", "r: last month's news vs deseasonalized visits (Q07)",
                        "URL-rule news; YELL's 43 months include the June 2022 flood.", labels=True,
                        y_format=R_FORMAT),
            table("tb_q07", at(0, 21, 6, 6), "q07_signal_comparison",
                  [("park_code", "Park", "text"), ("months", "Months", "int"),
                   ("corr_bookings_day1", "r bookings day 1", "r"),
                   ("corr_news_prev_month", "r news last month", "r"),
                   ("corr_search_prev_month", "r search last month", "r"),
                   ("corr_site_nights_same_month", "r site-nights same month", "r"),
                   ("corr_news_same_month", "r news same month", "r"),
                   ("r2_bookings", "R² bookings", "r"), ("r2_added_by_news", "R² added by news", "r")],
                  "In-sample: day-1 bookings move with deseasonalized visits in ZION and GRSM; last month's news "
                  "correlates at -0.42 to -0.03 in all five parks (Q07)",
                  "R² bookings: the share of the deseasonalized month-to-month variation in visits that day-1 "
                  "bookings explain; R² added by news: what last month's news adds beyond bookings."),
            text_box("t_q07_notes", at(0, 27, 6, 4), Q07_NOTES),
            text_box("t_foot2", at(0, 31, 6, 2), FOOTER_LINES),
        ]),
        ("p3_release_rush", "3 The 07:00 release rush", [
            text_box("t_p3", at(0, 0, 4, 2), RUSH_LINES),
            park_filter("f_park", at(4, 0, 2, 2), filtered, "Park"),
            stacked_bar("b_hour", at(0, 2, 4, 8), "hour_of_day_pt", "hour_label",
                        "Pacific hour of the order (07 = 07:00-07:59)", HOURS, "reservations",
                        "Timed camping reservations", "07:00 Pacific is the busiest hour of the day in all five parks",
                        "Timed camping reservations per Pacific hour of the order, stacked by park."),
            text_box("t_hour_read", at(4, 2, 2, 8), HOUR_READ),
            table("tb_q03", at(0, 10, 6, 6), "q03_release_rush",
                  [("park_code", "Park", "text"),
                   ("timed_camping_reservations", "Reservations", "count"),
                   ("busiest_hour_pct", "% at 07 PT, any day", "pct"),
                   ("busiest_cell_day_of_month", "Busiest day (07 PT)", "int"),
                   ("busiest_cell_pct", "% that hour", "pct"),
                   ("busiest_cell_first_15min_pct", "% first 15 min", "pct"),
                   ("second_cell_pct", "% 2nd-busiest hour", "pct"),
                   ("median_lead_days_busiest_hour", "Median days ahead, 07 PT", "days"),
                   ("median_lead_days_other_hours", "Median days ahead, other", "days")],
                  "Yosemite: 29.60% of its timed camping reservations in one hour of the month, the 15th at "
                  "07:00-07:59 PT (Q03)",
                  "Shares of each park's timed camping reservations. The busiest hour of the month is 07 PT on the "
                  "day shown: '% that hour' and '% first 15 min' are its shares, '% 2nd-busiest hour' the share of "
                  "the second-busiest hour of the month. Days ahead: from the order to the start of the stay, for "
                  "orders in the 07 PT hour of any day and in the other hours.",
                  hidden=[("busiest_hour_pt", "busiest_hour_pt", "int"),
                          ("busiest_cell_hour_pt", "busiest_cell_hour_pt", "int")]),
            text_box("t_foot3", at(0, 16, 6, 2), FOOTER_LINES),
        ]),
        ("p4_lakehouse", "4 Lakehouse: scale and grain", [
            text_box("t_pipeline", at(0, 0, 6, 5), PIPELINE_LINES),
            counter("c_tbdec", at(0, 5, 2, 3), "heft", "tb_decompressed", "TB of GDELT GKG scanned (decompressed)",
                    "1 TB = 10^12 bytes (fact_gkg_file).", TB_FORMAT),
            counter("c_tb", at(2, 5, 2, 3), "heft", "tb_downloaded", "TB downloaded from GDELT (zipped)",
                    "1 TB = 10^12 bytes (fact_gkg_file).", TB_FORMAT),
            counter("c_files", at(4, 5, 2, 3), "heft", "gkg_files_ok", "GKG files downloaded, MD5-checked and scanned",
                    "Of 403,694 listed: 128 missing on the server, 1 fails its MD5 check.", COUNT_FORMAT),
            counter("c_rec", at(0, 8, 2, 3), "heft", "gkg_records", "GDELT GKG records scanned",
                    "Records in the scanned GKG files (fact_gkg_file).", COUNT_FORMAT),
            counter("c_news", at(2, 8, 2, 3), "heft", "news_matches", "Park news matches, all dates",
                    "One row per GKG record, URL and park (fact_news_match).", COUNT_FORMAT),
            counter("c_res", at(4, 8, 2, 3), "heft", "reservations", "RIDB reservations with a stay start date",
                    "Counted in SQL; gross: the RIDB files have no cancellation status.", COUNT_FORMAT),
            table("tb_tables", at(0, 11, 6, 10), "star_tables",
                  [("sort_order", "#", "int"), ("star", "Star", "text"), ("table_name", "Table", "text"),
                   ("grain", "One row per", "text"), ("row_count", "Rows", "count")],
                  "The 13 star tables and their rows",
                  "Monthly star (09_star_schema) and detail star (10_detail_star), counted on the warehouse. "
                  "fact_reservation is row level and stays in the workspace."),
            table("tb_ladder", at(0, 21, 6, 4), "grain_ladder",
                  [("measure", "Measure", "text"), ("transaction_all_dates", "Transaction, all dates", "count"),
                   ("transaction_2015_2025", "Transaction, 2015-2025", "count"),
                   ("day_level_2015_2025", "Day level, 2015-2025", "count"),
                   ("month_level_2015_2025", "Month level, 2015-2025", "count")],
                  "One total at three grains: each step up is a GROUP BY (gates R2, R3, R6, R7, R9 of "
                  "10_detail_star)",
                  "Transaction: every row of the detail fact (GKG: every 15-minute file). 2015-2025: the days of "
                  "the 132 months 2015-01 to 2025-12. Day level: fact_park_day (GKG records: files summed by UTC "
                  "day). Month level: the monthly facts of 09_star_schema.",
                  hidden=[("sort_order", "#", "int")]),
            line("l_nights", at(0, 25, 6, 6), "site_nights_daily",
                 ("daily(calendar_date)", 'DATE_TRUNC("DAY", `calendar_date`)'), "Night",
                 "camping_site_nights", "Camping site-nights", "Camping site-nights per night, FY2021-FY2025",
                 "Camping site-nights per park and night.",
                 events=[("2022-06-17", "YELL's peak, 2022-06-17: June 2022 flood closure")]),
            text_box("t_nights_notes", at(0, 31, 6, 3), NIGHTS_NOTES),
            text_box("t_foot4", at(0, 34, 6, 2), FOOTER_LINES),
        ]),
    ]

def build(root: Path = ROOT) -> dict:
    """The dashboard as a dict: datasets (each its source text) and pages."""
    datasets = [{"displayName": d.name, "name": d.name,
                 "queryLines": dataset_text(d, root).splitlines(keepends=True)} for d in DATASETS]
    return {"datasets": datasets,
            "pages": [{"displayName": title, "layout": widgets, "name": name, "pageType": "PAGE_TYPE_CANVAS"}
                      for name, title, widgets in pages()]}


def render(dashboard: dict) -> str:
    return json.dumps(dashboard, ensure_ascii=False, indent=2, sort_keys=True) + "\n"


# ---------------------------------------------------------------- rules on the file

EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
HEX_ID = re.compile(r"(?<![0-9a-fA-F])[0-9a-fA-F]{16,}(?![0-9a-fA-F])")  # warehouse ids 16, dashboard ids 32
LONG_NUMBER = re.compile(r"(?<!\d)\d{13,}(?!\d)")
PARAMETER = re.compile(r"(^|[^:\w]):[A-Za-z_]\w*")
BACKTICKED = re.compile(r"`([^`]+)`")


def widgets_of(page: dict) -> list:
    return [item["widget"] for item in page["layout"]]


def validate(dashboard: dict, root: Path = ROOT) -> list:
    """Checks a built or loaded dashboard and returns the problems found (an empty list: no problem).
      S1 the top-level keys are datasets and pages; the numbers of pages and datasets are within the limits
      S2 the dataset names are unique and are those of DATASETS, in order; each dataset has a query
      M1 each dataset text is its source file; no ';' outside comments, no :parameter, no row-level output column
      S6 unique page and widget names; canvas pages without layoutVersion (6 columns); each widget inside the grid
         and on no other widget
      S3 every widget query reads a dataset of the file
      S4 a text box has no spec and no query; every other widget has a spec whose (widgetType, version) is in SHAPES,
         at least one query, and (widgetType, version, disaggregated) of SHAPES in each query; no field name
         repeats within a query; every backticked column of a field is an output column of its dataset; every field
         an encoding names is a field of its own query; every hidden table column is a column of its dataset;
         annotations only on line charts, each a labelled vertical line at a DATETIME day
      F1 one filter widget, bound to exactly the datasets marked park_filter, with the generated query names
      S7 no e-mail address, number of 13 or more digits, hex string of 16 or more characters other than the
         generated MD5 names, workspace path or host, or warehouse_id key"""
    problems = []
    add = problems.append

    # S1 structure and limits
    if sorted(dashboard) != ["datasets", "pages"]:
        add(f"S1: top-level keys {sorted(dashboard)}, expected datasets and pages")
        return problems
    if not 1 <= len(dashboard["pages"]) <= MAX_PAGES:
        add(f"S1: {len(dashboard['pages'])} pages, allowed 1 to {MAX_PAGES}")
    if not 1 <= len(dashboard["datasets"]) <= MAX_DATASETS:
        add(f"S1: {len(dashboard['datasets'])} datasets, allowed 1 to {MAX_DATASETS}")

    # S2 datasets: unique names, a query, exactly the datasets of the manifest
    names = [d.get("name") for d in dashboard["datasets"]]
    if len(set(names)) != len(names):
        add(f"S2: dataset names repeat: {names}")
    if names != [d.name for d in DATASETS]:
        add(f"S2: datasets {names}, expected {[d.name for d in DATASETS]}")
    texts = {}
    for d in dashboard["datasets"]:
        lines = d.get("queryLines")
        if not (isinstance(lines, list) and lines and all(isinstance(s, str) for s in lines)) and not d.get("query"):
            add(f"S2: dataset {d.get('name')} has no query")
            continue
        texts[d["name"]] = "".join(lines) if lines else d["query"]

    # M1 each dataset is its source text; one statement, no parameter, no row-level output column
    for name, text in texts.items():
        if name not in BY_NAME:
            continue
        if text != dataset_text(BY_NAME[name], root):
            add(f"M1: dataset {name} differs from {BY_NAME[name].path}")
        code = code_only(text)
        if ";" in code:
            add(f"M1: dataset {name} has a ';' outside comments (more than one statement)")
        if PARAMETER.search(code):
            add(f"M1: dataset {name} has a :parameter marker")
        row_level = sorted(set(BY_NAME[name].columns) & ROW_LEVEL_COLUMNS)
        if row_level:
            add(f"M1: dataset {name} returns row-level columns {row_level}")

    # S6 pages and positions
    page_names = [p.get("name") for p in dashboard["pages"]]
    if len(set(page_names)) != len(page_names):
        add(f"S6: page names repeat: {page_names}")
    widget_names = []
    for page in dashboard["pages"]:
        if page.get("pageType") != "PAGE_TYPE_CANVAS" or "layoutVersion" in page:
            add(f"S6: page {page.get('name')} is not a 6-column canvas page")
        if len(page["layout"]) > MAX_WIDGETS_PER_PAGE:
            add(f"S6: page {page.get('name')} has more than {MAX_WIDGETS_PER_PAGE} widgets")
        cells = {}
        for item in page["layout"]:
            w, p = item["widget"], item["position"]
            widget_names.append(w["name"])
            if min(p["x"], p["y"]) < 0 or min(p["width"], p["height"]) < 1 or p["x"] + p["width"] > GRID_COLUMNS:
                add(f"S6: widget {w['name']} is outside the {GRID_COLUMNS}-column grid: {p}")
            for x in range(p["x"], p["x"] + p["width"]):
                for y in range(p["y"], p["y"] + p["height"]):
                    if (x, y) in cells:
                        add(f"S6: widgets {cells[(x, y)]} and {w['name']} overlap at x={x}, y={y}")
                    cells[(x, y)] = w["name"]
    if len(set(widget_names)) != len(widget_names):
        add(f"S6: widget names repeat: {widget_names}")

    # S3, S4 a text box is only text; every other widget has a shape of SHAPES and at least one query, and reads
    # datasets of the file; every column a field uses is an output column of the dataset; every field an encoding
    # names is a field of its own query (main_query, or the query that a filter field names)
    types_and_versions = {(t, v) for t, v, _ in SHAPES}
    for page in dashboard["pages"]:
        for w in widgets_of(page):
            if "multilineTextboxSpec" in w:
                if "spec" in w or "queries" in w:
                    add(f"S4: widget {w['name']} is a text box with a spec or queries")
                continue
            spec = w.get("spec")
            if not isinstance(spec, dict):
                add(f"S4: widget {w['name']} has neither a text nor a spec")
                continue
            if (spec.get("widgetType"), spec.get("version")) not in types_and_versions:
                add(f"S4: widget {w['name']} has (widgetType, version) ({spec.get('widgetType')}, "
                    f"{spec.get('version')}), not one of SHAPES")
            if not w.get("queries"):
                add(f"S4: widget {w['name']} has no query")
            by_query = {}
            for q in w.get("queries", []):
                field_names = [f["name"] for f in q["query"]["fields"]]
                by_query[q["name"]] = set(field_names)
                repeated = sorted({n for n in field_names if field_names.count(n) > 1})
                if repeated:
                    add(f"S4: widget {w['name']} has the field names {repeated} more than once in query {q['name']}")
                shape = (spec.get("widgetType"), spec.get("version"), q["query"].get("disaggregated"))
                if shape not in SHAPES:
                    add(f"S4: widget {w['name']} has (widgetType, version, disaggregated) {shape}, not one of SHAPES")
                dataset = q["query"]["datasetName"]
                if dataset not in texts:
                    add(f"S3: widget {w['name']} reads dataset {dataset}, not in the file")
                    continue
                for f in q["query"]["fields"]:
                    for col in BACKTICKED.findall(f["expression"]):
                        if col not in BY_NAME[dataset].columns and col != "associative_filter_predicate_group":
                            add(f"S4: widget {w['name']} uses column {col}, not an output column of {dataset}")
            for key, value in spec.get("encodings", {}).items():
                for e in value if isinstance(value, list) else [value]:
                    if not isinstance(e, dict) or "fieldName" not in e:
                        continue
                    query = e.get("queryName", "main_query")
                    if query not in by_query:
                        add(f"S4: widget {w['name']} encodes {key} from {query}, not one of its queries")
                    elif e["fieldName"] not in by_query[query]:
                        add(f"S4: widget {w['name']} encodes {e['fieldName']} ({key}), not a field of {query}")
            for a in spec.get("annotations", []):
                enc = a.get("encodings", {}) if isinstance(a, dict) else {}
                x, label = enc.get("x", {}), enc.get("label", {}).get("value")
                if (spec.get("widgetType") != "line" or a.get("type") != "vertical-line"
                        or x.get("dataType") != "DATETIME" or not DATE_VALUE.fullmatch(str(x.get("dataValue")))
                        or not (isinstance(label, str) and label)):
                    add(f"S4: widget {w['name']} has an annotation that is not a labelled vertical line at a day "
                        f"on a line chart")
            for col in spec.get("invisibleColumns", []) if w.get("queries") else []:
                dataset = w["queries"][0]["query"]["datasetName"]
                if col["name"] not in BY_NAME.get(dataset, Dataset("", "", (), (0, 0), False)).columns:
                    add(f"S4: widget {w['name']} hides {col['name']}, not a column of {dataset}")

    # F1 the Park filter binds exactly the datasets marked park_filter, each once, on park_code
    filters = [w for page in dashboard["pages"] for w in widgets_of(page)
               if w.get("spec", {}).get("widgetType", "").startswith("filter")]
    expected = sorted(d.name for d in DATASETS if d.park_filter)
    if len(filters) != 1:
        add(f"F1: {len(filters)} filter widgets, expected 1")
    for w in filters:
        bound = sorted(q["query"]["datasetName"] for q in w["queries"])
        if bound != expected:
            add(f"F1: filter {w['name']} binds {bound}, expected {expected}")
        for q in w["queries"]:
            if q["name"] != filter_query_name(q["query"]["datasetName"], "park_code"):
                add(f"F1: filter query name {q['name']} is not the generated name")

    # S7 nothing that identifies a person, a workspace or a warehouse
    raw = json.dumps(dashboard, ensure_ascii=False)
    for label, found in (("an e-mail address", EMAIL.search(raw)),
                         ("a long number (workspace id?)", LONG_NUMBER.search(raw))):
        if found:
            add(f"S7: the file holds {label}: {found.group(0)[:3]}...")
    generated = {md5_hex(DASHBOARD_KEY)} | {md5_hex(d.name) for d in DATASETS}  # the filter query names
    for found in HEX_ID.finditer(raw):
        if found.group(0).lower() not in generated:
            add(f"S7: the file holds a hex id of {len(found.group(0))} characters: {found.group(0)[:3]}...")
    for marker in ("/Users/", "/Workspace", "databricks.com", "cloud.databricks", "dbc-", '"warehouse_id"'):
        if marker in raw:
            add(f"S7: the file holds {marker!r}")
    return problems


def main(argv: list | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--check", action="store_true", help="compare the committed file with a fresh build")
    args = parser.parse_args(argv)
    dashboard = build()
    problems = validate(dashboard)
    if problems:
        print("\n".join(problems))
        print(f"FAILED: {len(problems)} problem(s) in the built dashboard")
        return 1
    content = render(dashboard)
    widgets = sum(len(p["layout"]) for p in dashboard["pages"])
    rel = OUT.relative_to(ROOT).as_posix()
    if args.check:
        if not OUT.exists() or OUT.read_bytes() != content.encode("utf-8"):
            print(f"{rel} differs from a fresh build of its sources: run python src/dashboard_build.py")
            return 1
        print(f"{rel}: {len(dashboard['datasets'])} datasets, {len(dashboard['pages'])} pages, {widgets} widgets")
        print("dashboard file matches its sources")
        return 0
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_bytes(content.encode("utf-8"))
    print(f"written: {rel} ({len(dashboard['datasets'])} datasets, {len(dashboard['pages'])} pages, {widgets} widgets)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
