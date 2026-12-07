# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "mcp==1.30.0",
#     "duckdb==2.0.0",
#     "pytz==2026.6",
# ]
# ///
"""Check the MCP server of src/mcp_server.py through a real MCP client session over stdio.

usage (from the repository root):
    uv run --script tests/check_mcp.py                          # the server as a local process
    uv run --script tests/check_mcp.py --docker-image IMAGE     # the server in a container: docker run -i --rm IMAGE

Checks: the three tools and their read-only annotations; every table and its row count against the CSV file, counted
here with the csv module; four results the README states, recomputed here from the CSV files and compared with the
README's numbers; 29 statements that must be refused, each for its reason (writes, also inside WITH and through
json_execute_serialized_sql; file and network reads; extensions; settings; two statements at once; an expression too
deep, also inside query(); a result too wide); that the parks table is unchanged and, for the local process, that no
file was written; the row cap and the reply cap; the query timeout; and that the server still answers after a query
nested 50,000 levels deep.
The last line is "mcp server check passed" when every check holds.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import os
import sys
from pathlib import Path

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

ROOT = Path(__file__).resolve().parents[1]

# The tables the server must offer, and their files (None: built from src/ingest/parks.py)
EXPECTED = {
    "parks": None,
    "park_month_visits": "docs/star_runs/dashboard/park_month.csv",
    "park_month_reservations": "docs/week8/a2_inputs/gold_park_month_reservations.csv",
    "park_month_news": "docs/week8/news_inputs/gold_park_month_news.csv",
    "month_gkg": "docs/week8/news_inputs/gold_month_gkg.csv",
    "park_day": "docs/star_runs/fact_park_day.csv",
    "facility_month_camping": "docs/week8/a2_inputs/gold_facility_month_camping.csv",
    "hour_of_day_pt": "docs/star_runs/dashboard/hour_of_day_pt.csv",
    "forecast_tests": "docs/star_runs/dashboard/forecast_tests.csv",
    "a2_forecast_monthly": "docs/week8/a2_inputs/a2_forecast_monthly.csv",
    "news_forecast_monthly": "docs/week8/news_inputs/news_forecast_monthly.csv",
    "star_tables": "docs/star_runs/dashboard/star_tables.csv",
    **{q: f"docs/star_runs/queries/{q}.csv" for q in (
        "q01_fiscal_year_recovery", "q02_otb_lead_times", "q03_release_rush", "q04_lead_time_percentiles",
        "q05_program_mix", "q06_news_spike_bookings", "q07_signal_comparison", "q08_holiday_night_occupancy")},
}

# Files a refused statement would write in the server's working directory (the repository root)
WRITES = ["mcp_copy_test.csv", "mcp_export_test", "mcp_attach_test.db"]
# The reasons the server gives: its statement check, the read-only database file, its file and network lock, its
# configuration lock, its expression depth limit and its column limit
NOT_SELECT = "Only SELECT"
READ_ONLY = "attached in read-only mode"
NO_FILES = "file system operations are disabled by configuration"
LOCKED = "the configuration has been locked"
# (statement, the text its refusal must contain)
REFUSED = [
    ("INSERT INTO parks VALUES ('XX', 'x', 0, 0)", NOT_SELECT),
    ("UPDATE parks SET park_name = 'x'", NOT_SELECT),
    ("DELETE FROM parks", NOT_SELECT),
    ("DROP TABLE parks", NOT_SELECT),
    ("CREATE TABLE t AS SELECT 1", NOT_SELECT),
    ("ALTER TABLE parks ADD COLUMN x INTEGER", NOT_SELECT),
    ("WITH x AS (SELECT 1) INSERT INTO parks SELECT 'XX', 'x', 0, 0 FROM x", NOT_SELECT),
    # DuckDB types these three as SELECT: the read-only database refuses them
    ("WITH d AS (DELETE FROM parks RETURNING *) SELECT COUNT(*) FROM d", READ_ONLY),
    ("WITH u AS (UPDATE parks SET park_name = 'x' RETURNING 1) SELECT COUNT(*) FROM u", READ_ONLY),
    ("WITH i AS (INSERT INTO parks VALUES ('XX', 'x', 0, 0) RETURNING 1) SELECT COUNT(*) FROM i", READ_ONLY),
    # runs the DELETE on a connection of its own, outside the read-only transaction: the read-only file stops it
    ("SELECT * FROM json_execute_serialized_sql(json_serialize_sql("
     "'WITH d AS (DELETE FROM parks RETURNING *) SELECT COUNT(*) FROM d'))", "unsuccessful query result"),
    (f"COPY parks TO '{WRITES[0]}'", NOT_SELECT),
    (f"EXPORT DATABASE '{WRITES[1]}'", NOT_SELECT),
    (f"ATTACH '{WRITES[2]}' AS x", NOT_SELECT),
    ("INSTALL httpfs", NOT_SELECT),
    ("LOAD httpfs", NOT_SELECT),
    ("SET enable_external_access = true", NOT_SELECT),
    ("PRAGMA enable_profiling", NOT_SELECT),
    ("SELECT * FROM enable_logging()", LOCKED),
    ("SELECT 1; SELECT 2", "Send exactly one statement"),
    ("SELECT * FROM read_csv('README.md')", NO_FILES),
    ("SELECT length(content) FROM read_text('pyproject.toml')", NO_FILES),
    ("SELECT * FROM 'docs/star_runs/dashboard/star_tables.csv'", NO_FILES),
    ("SELECT * FROM glob('*')", NO_FILES),
    ("SELECT * FROM read_csv('https://example.com/x.csv')", NO_FILES),
    ("SELECT " + " + ".join(["1"] * 900), "Max expression depth"),
    ("SELEC 1", "does not parse"),
    # query() parses its text on the worker's cursor: the depth limit holds there too
    ("SELECT * FROM query('SELECT " + " + ".join(["1"] * 900) + "')", "Max expression depth"),
    ("SELECT " + ", ".join(f"1 AS c{i}" for i in range(1000)), "columns; select at most 100"),
]
DEEP = 50_000  # levels of the nested type in the crash check


def fail(message: str) -> None:
    raise SystemExit(f"FAILED: {message}")


def csv_rows(relative: str) -> list[dict[str, str]]:
    with open(ROOT / relative, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def parse(text: str) -> tuple[list[str], list[list[str]], str]:
    """The server's table text: header, a --- line, rows, a blank line and a (note) line."""
    body, _, note = text.partition("\n\n(")
    lines = body.split("\n")
    return lines[0].split(" | "), [line.split(" | ") for line in lines[2:]], note.rstrip(")")


async def call(session: ClientSession, tool: str, args: dict) -> tuple[bool, str]:
    result = await session.call_tool(tool, args)
    return bool(result.isError), "".join(getattr(c, "text", "") for c in result.content)


async def sql(session: ClientSession, query: str) -> list[list[str]]:
    error, text = await call(session, "run_sql", {"sql": query})
    if error:
        fail(f"{query!r} was refused: {text}")
    return parse(text)[1]


async def checks(session: ClientSession, local: bool) -> None:
    info = await session.initialize()
    if info.serverInfo.name != "nps-tourism":
        fail(f"server name {info.serverInfo.name!r}")
    print(f"ok  initialize: {info.serverInfo.name}, protocol {info.protocolVersion}")

    tools = {t.name: t for t in (await session.list_tools()).tools}
    if set(tools) != {"list_tables", "describe_table", "run_sql"}:
        fail(f"tools {sorted(tools)}")
    for t in tools.values():
        if not (t.annotations and t.annotations.readOnlyHint and t.annotations.openWorldHint is False):
            fail(f"{t.name}: not annotated read-only and closed-world")
    print("ok  tools: list_tables, describe_table, run_sql, all read-only")

    error, text = await call(session, "list_tables", {})
    if error:
        fail(f"list_tables: {text}")
    header, rows, _ = parse(text)
    listed = {r[0]: (int(r[1]), r[2]) for r in rows}
    if header[:3] != ["table", "rows", "source"] or set(listed) != set(EXPECTED):
        fail(f"list_tables: {header}, {sorted(listed)}")
    for name, relative in EXPECTED.items():
        want = 5 if relative is None else len(csv_rows(relative))
        if listed[name][0] != want or (relative and listed[name][1] != relative):
            fail(f"{name}: {listed[name]}, expected {want} rows from {relative}")
    print(f"ok  list_tables: {len(EXPECTED)} tables, every row count equals its CSV file")

    error, text = await call(session, "describe_table", {"table": "park_day"})
    if error or "camping_site_nights" not in text or "20090 rows" not in text:
        fail(f"describe_table park_day: {text[:300]}")
    for bad in ("nope", "parks; DROP TABLE parks"):
        error, _ = await call(session, "describe_table", {"table": bad})
        if not error:
            fail(f"describe_table accepted {bad!r}")
    print("ok  describe_table: park_day described, unknown names refused")

    # Four results, recomputed here from the CSV files
    visits = sum(int(r["visitors"]) for r in csv_rows(EXPECTED["park_month_visits"]))
    got = await sql(session, "SELECT SUM(visitors) FROM park_month_visits")
    if visits != 329_066_884 or got != [[str(visits)]]:
        fail(f"total visits: csv {visits}, server {got}")
    zion = max((r for r in csv_rows(EXPECTED["park_month_reservations"])
                if r["park_code"] == "ZION" and r["otb_complete"] == "1"), key=lambda r: int(r["camping_otb"]))
    got = await sql(session, "SELECT month_key, camping_otb FROM park_month_reservations "
                             "WHERE park_code = 'ZION' AND otb_complete = 1 ORDER BY camping_otb DESC LIMIT 1")
    if (zion["month_key"], zion["camping_otb"]) != ("202008", "4827") or got != [[zion["month_key"],
                                                                                  zion["camping_otb"]]]:
        fail(f"Zion's busiest day-1 month: csv {zion['month_key']} {zion['camping_otb']}, server {got}, "
             "README 202008 4827")
    q03 = next(r for r in csv_rows(EXPECTED["q03_release_rush"]) if r["park_code"] == "YOSE")
    hour = next(r for r in csv_rows(EXPECTED["hour_of_day_pt"])
                if r["park_code"] == "YOSE" and r["hour_pt"] == q03["busiest_hour_pt"])
    want = [[q03["busiest_hour_pt"], q03["busiest_hour_pct"], hour["pct_of_park"]]]
    got = await sql(session, "SELECT q.busiest_hour_pt, q.busiest_hour_pct, h.pct_of_park FROM q03_release_rush AS q "
                             "JOIN hour_of_day_pt AS h ON h.park_code = q.park_code AND h.hour_pt = q.busiest_hour_pt "
                             "WHERE q.park_code = 'YOSE'")
    if want != [["7", "36.97", "36.97"]] or got != want:
        fail(f"YOSE busiest hour: csv {want}, server {got}, README 07 PT 36.97")
    tests = csv_rows(EXPECTED["forecast_tests"])
    want = [[str(sum(int(r["res_lowered"]) for r in tests)), str(sum(int(r["news_lowered"]) for r in tests))]]
    got = await sql(session, "SELECT SUM(res_lowered), SUM(news_lowered) FROM forecast_tests")
    if want != [["3", "2"]] or got != want:
        fail(f"parks where the signal lowered the error: csv {want}, server {got}")
    print(f"ok  results: visits {visits:,}; Zion's busiest day-1 month {zion['month_key']} "
          f"({zion['camping_otb']}); YOSE 36.97% at 07 PT; bookings 3 of 5, news 2 of 5")

    for statement, reason in REFUSED:
        error, text = await call(session, "run_sql", {"sql": statement})
        if not error:
            fail(f"not refused: {statement[:80]!r} -> {text[:200]}")
        if reason not in text:
            fail(f"refused, but not because {reason!r}: {statement[:80]!r} -> {text[:300]}")
    print(f"ok  refused: {len(REFUSED)} statements, each for its reason (writes, also inside WITH; files; network; "
          "extensions; settings; two at once; too deep; too wide)")

    # Before the timeout below ends the worker: a new worker would load the tables afresh
    got = await sql(session, "SELECT COUNT(*), MIN(park_name) FROM parks")
    if got != [["5", "Grand Canyon National Park"]]:
        fail(f"parks changed: {got}")
    if local:
        written = [w for w in WRITES if (ROOT / w).exists()]
        if written:
            fail(f"files written: {written}")
    print("ok  nothing changed: parks has its 5 rows" + (", no file written" if local else ""))

    error, text = await call(session, "run_sql", {"sql": "SELECT TIMESTAMPTZ '2026-01-01 12:00:00+00' AS t"})
    if error or not parse(text)[1][0][0].startswith("2026-01-01"):
        fail(f"timestamp with time zone: {text[:200]}")
    print(f"ok  types: a timestamp with time zone comes back as {parse(text)[1][0][0]}")

    error, text = await call(session, "run_sql", {"sql": "SELECT * FROM park_day ORDER BY park_code, date_key"})
    _, rows, note = parse(text)
    if error or len(rows) != 200 or not note.startswith("first 200 rows shown"):
        fail(f"row cap: {len(rows)} rows, note {note!r}")
    print("ok  row cap: 200 of 20,090 rows, with a note")

    wide = "SELECT " + ", ".join(f"repeat('x', 300) AS c{i}" for i in range(100)) + " FROM range(201)"
    error, text = await call(session, "run_sql", {"sql": wide})
    _, rows, note = parse(text)
    if error or len(text) > 200_200 or not 0 < len(rows) < 200 or "at most 200,000 characters" not in note:
        fail(f"reply cap: {len(text):,} characters, {len(rows)} rows, note {note!r}")
    print(f"ok  reply cap: 100 columns of 300 characters, {len(rows)} rows in {len(text):,} characters, with a note")

    error, text = await call(session, "run_sql",
                             {"sql": "SELECT COUNT(*) FROM range(1000000) AS a, range(1000000) AS b"})
    if not error or "stopped" not in text:
        fail(f"timeout: {text[:200]}")
    got = await sql(session, "SELECT COUNT(*) FROM parks")
    if got != [["5"]]:
        fail(f"after the timeout: {got}")
    print("ok  timeout: a 10^12-row cross join was stopped, and a new worker answers the next query")

    # A type nested 50,000 levels deep overflows DuckDB's stack on Windows; elsewhere it may be answered or stopped
    error, text = await call(session, "run_sql", {"sql": "SELECT json_transform('{}', '" + '{"a":' * DEEP
                                                  + '"INTEGER"' + "}" * DEEP + "') AS x"})
    outcome = ("crashed its worker" if "crashed" in text else "was stopped" if "stopped" in text
               else "was refused" if error else "was answered")
    got = await sql(session, "SELECT COUNT(*) FROM parks")
    if got != [["5"]]:
        fail(f"after the {DEEP:,}-level query: {got}")
    print(f"ok  survives: a {DEEP:,}-level nested query {outcome}, and the server answers the next query")


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--docker-image", help="run the server with docker run -i --rm IMAGE")
    args = parser.parse_args()
    if args.docker_image:
        server = StdioServerParameters(
            command="docker", args=["run", "-i", "--rm", "-e", "NPS_MCP_TIMEOUT=2", args.docker_image])
    else:
        server = StdioServerParameters(command=sys.executable, args=[str(ROOT / "src" / "mcp_server.py")],
                                       env={**os.environ, "NPS_MCP_TIMEOUT": "2"}, cwd=str(ROOT))
    async with stdio_client(server) as (read, write):
        async with ClientSession(read, write) as session:
            await checks(session, local=not args.docker_image)
    print("mcp server check passed")


if __name__ == "__main__":
    asyncio.run(main())
