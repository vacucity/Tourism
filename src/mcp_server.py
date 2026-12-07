# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "mcp==1.30.0",
#     "duckdb==2.0.0",
#     "pytz==2026.6",
# ]
# ///
"""MCP server: Claude explores the lakehouse results with read-only SQL.

At start the server loads 20 tables into a temporary DuckDB database file: the five parks of src/ingest/parks.py and
19 committed aggregate CSV files (TABLES below), among them four Gold tables, fact_park_day and the results of the
eight queries as they ran on Databricks. A worker process opens the file read-only, turns off every file and network
access of the database, and runs each client query in a read-only transaction. The server needs no credentials and
serves no private data: row-level reservations never leave the Databricks workspace.

A query that runs longer than NPS_MCP_TIMEOUT seconds (default 30), or crashes DuckDB, ends only the worker: the
client gets an error, and the next call starts a new worker.

Tools (all read-only):
- list_tables: every table with its row count, source file and meaning
- describe_table: the columns and types of one table, and its first rows
- run_sql: one SELECT (or WITH ... SELECT); at most 200 rows, 100 columns and 200,000 characters come back

Run from the repository root:
    uv run --script src/mcp_server.py           # the server on stdio (Claude Code reads .mcp.json)
    uv run --script src/mcp_server.py --check   # load every table, print the row counts and exit
The dependencies are pinned above and in src/mcp_server.py.lock; the project environment (pyproject.toml) is not used.
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import queue
import shutil
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

import duckdb
from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.server import Settings
from mcp.types import ToolAnnotations

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "ingest"))
from parks import PARKS  # noqa: E402  (src/ingest/parks.py: the single source of park names)

MAX_ROWS = 200          # rows returned by run_sql; the rest is cut, with a note
MAX_COLUMNS = 100       # columns a result may have
MAX_CELL = 300          # characters per returned cell
MAX_REPLY = 200_000     # characters per reply; rows beyond it are cut, with a note
PREVIEW_ROWS = 5        # rows shown by describe_table
# Seconds before a call is stopped and its worker ended; the test sets NPS_MCP_TIMEOUT lower
TIMEOUT_SECONDS = float(os.environ.get("NPS_MCP_TIMEOUT", "30"))
LOAD_SECONDS = 300      # seconds a new worker may take to load the tables

QUERIES = "docs/star_runs/queries"
DASHBOARD = "docs/star_runs/dashboard"
A2 = "docs/week8/a2_inputs"
NEWS = "docs/week8/news_inputs"

# Table name -> (CSV file relative to the repository root, meaning). Every file is committed; none is row-level.
TABLES: dict[str, tuple[str | None, str]] = {
    "parks": (None, "The five parks: park_code (YELL, YOSE, GRCA, ZION, GRSM), park_name, latitude, longitude "
                    "(src/ingest/parks.py)."),
    "park_month_visits": (
        f"{DASHBOARD}/park_month.csv",
        "NPS recreation visits per park and calendar month, 2015-01 to 2025-12: the visits of fact_park_month. "
        "month_key is YYYYMM."),
    "park_month_reservations": (
        f"{A2}/gold_park_month_reservations.csv",
        "Recreation.gov reservations per park and month, counted in the month the stay starts; the Gold table "
        "behind fact_park_month_reservations. camping_otb = camping reservations ordered before 00:00 UTC on day 1 "
        "of the month (on the books); compare months only where otb_complete = 1. Counts are gross (the files have "
        "no cancellations) and NULL in 2025-10 to 2025-12."),
    "park_month_news": (
        f"{NEWS}/gold_park_month_news.csv",
        "GDELT news matches per park and month; the Gold table behind fact_park_month_news. news_all = records "
        "naming the park in full; news_url = those whose URL path holds the name (rule R0, precision 0.50 on a "
        "fresh sample); *_per_million = per million GKG records of the month."),
    "month_gkg": (
        f"{NEWS}/gold_month_gkg.csv",
        "The GDELT scan per month; the Gold table behind fact_month_gkg. coverage = files_ok / slots. The "
        "archive starts on 2015-02-18, so 2015-01 has no files."),
    "park_day": (
        "docs/star_runs/fact_park_day.csv",
        "fact_park_day of the detail star as exported: one row per park and day, 2015-01-01 to 2025-12-31; "
        "date_key is YYYYMMDD. Reservation counts by stay start day (camping_otb and all_otb keep the monthly cut: "
        "ordered before day 1 of the stay's month), camping_site_nights = camping reservations occupying that "
        "night, news counts by the UTC day of the GDELT file. Reservation columns are NULL after 2025-09-30, news "
        "columns on days without a scanned GDELT file."),
    "facility_month_camping": (
        f"{A2}/gold_facility_month_camping.csv",
        "Camping reservations per campground and month of stay start, 51 campgrounds, 2014-09 to 2025-09: "
        "stays, paid0_stays (total paid 0) and otb (on the books at day 1)."),
    "hour_of_day_pt": (
        f"{DASHBOARD}/hour_of_day_pt.csv",
        "Camping reservations by the Pacific-time hour they were ordered, per park; only the files with order "
        "times (FY2018-FY2025). pct_of_park = share of the park's total."),
    "forecast_tests": (
        f"{DASHBOARD}/forecast_tests.csv",
        "The two pre-registered held-out tests per park, 21 months (2024-01 to 2025-09): mape_b = seasonal "
        "forecast, mape_r = seasonal forecast adjusted by the signal (bookings: test A2; news: the news test). "
        "res_lowered and news_lowered are 1 where R has the lower MAPE."),
    "a2_forecast_monthly": (
        f"{A2}/a2_forecast_monthly.csv",
        "Test A2 (bookings) per park and month: visitors, day-1 camping bookings, forecasts B and R and their "
        "absolute percentage errors; period = train, held_out or closed (2020-03 to 2020-12)."),
    "news_forecast_monthly": (
        f"{NEWS}/news_forecast_monthly.csv",
        "The news test per park and month: visitors, last month's news per million GKG records, forecasts B and R "
        "and their absolute percentage errors; period = train, held_out or closed."),
    "star_tables": (
        f"{DASHBOARD}/star_tables.csv",
        "The 13 tables of the two star schemas on Databricks, with their grain and row count."),
    "q01_fiscal_year_recovery": (
        f"{QUERIES}/q01_fiscal_year_recovery.csv",
        "Query result: through the 2020 closures and after, did camping and news move with visits, year by year?"),
    "q02_otb_lead_times": (
        f"{QUERIES}/q02_otb_lead_times.csv",
        "Query result: how far ahead do camping reservations anticipate a month's visits?"),
    "q03_release_rush": (
        f"{QUERIES}/q03_release_rush.csv",
        "Query result: when are campsites booked? The busiest hour of the day and of the month, in Pacific time."),
    "q04_lead_time_percentiles": (
        f"{QUERIES}/q04_lead_time_percentiles.csv",
        "Query result: how far ahead are campsites booked, and did it change after 2020?"),
    "q05_program_mix": (
        f"{QUERIES}/q05_program_mix.csv",
        "Query result: what is inside all reservations? The program mix per park and fiscal year, next to visits."),
    "q06_news_spike_bookings": (
        f"{QUERIES}/q06_news_spike_bookings.csv",
        "Query result: are news spikes about a park followed by more bookings?"),
    "q07_signal_comparison": (
        f"{QUERIES}/q07_signal_comparison.csv",
        "Query result: once seasonality is removed, which signal moves with visits, and how much does news add?"),
    "q08_holiday_night_occupancy": (
        f"{QUERIES}/q08_holiday_night_occupancy.csv",
        "Query result: do weekends and holiday weekends fill the campgrounds, in summer and the rest of the year?"),
}

INSTRUCTIONS = """Read-only SQL (DuckDB dialect) over the results of the NPS tourism lakehouse: five national parks,
visits per month, Recreation.gov reservations and GDELT news, 2015-2025. Call list_tables first, then
describe_table. Park codes: YELL Yellowstone, YOSE Yosemite, GRCA Grand Canyon, ZION Zion, GRSM Great Smoky
Mountains. month_key is YYYYMM and date_key YYYYMMDD. The q01-q08 tables are the saved results of the SQL files in
databricks/queries, as they ran on Databricks. Correlations in these tables are not causes."""


def build(database: Path) -> None:
    """Load every table into a new database file."""
    con = duckdb.connect(str(database))
    con.execute("CREATE TABLE parks (park_code VARCHAR, park_name VARCHAR, latitude DOUBLE, longitude DOUBLE)")
    con.executemany("INSERT INTO parks VALUES (?, ?, ?, ?)",
                    [(code, info["name"], info["latitude"], info["longitude"]) for code, info in PARKS.items()])
    for name, (relative, _) in TABLES.items():
        if relative is None:
            continue
        path = ROOT / relative
        if not path.is_file():
            raise SystemExit(f"{name}: {relative} not found")
        # Names come from TABLES above, never from a client; sample_size = -1 reads every row to pick the types
        con.execute(f"CREATE TABLE {name} AS SELECT * FROM read_csv(?, header = true, sample_size = -1)",
                    [str(path)])
    con.close()


def connect(database: Path) -> duckdb.DuckDBPyConnection:
    """Open the database file read-only, then turn off file, network and extension access for good."""
    con = duckdb.connect(str(database), read_only=True)
    # The first timestamp with time zone imports pytz; do it now rather than inside a client's query
    con.execute("SELECT TIMESTAMPTZ '2000-01-01 00:00:00+00'").fetchall()
    for setting in ("SET temp_directory = ''",              # a big sort or join fails instead of spilling to disk
                    "SET memory_limit = '2GB'",
                    "SET GLOBAL max_expression_depth = 250",  # for every cursor and query('...') too
                    "SET autoinstall_known_extensions = false",
                    "SET autoload_known_extensions = false",
                    "SET enable_external_access = false",   # no file, URL, COPY, ATTACH, INSTALL or LOAD
                    "SET lock_configuration = true"):       # and no SET can turn any of it back
        con.execute(setting)
    return con


def _cell(value: object) -> str:
    if value is None:
        return "NULL"
    text = value.isoformat() if isinstance(value, (datetime.date, datetime.datetime)) else str(value)
    text = text.replace("|", "/").replace("\n", " ")
    return text if len(text) <= MAX_CELL else text[:MAX_CELL] + "..."


def _line(values: tuple | list) -> str:
    return " | ".join(_cell(v) for v in values)


def _table(columns: list[str], rows: list[tuple]) -> str:
    return "\n".join([_line(columns), " | ".join("---" for _ in columns)] + [_line(row) for row in rows])


def _query(con: duckdb.DuckDBPyConnection, sql: str, limit: int) -> tuple[list[str], list[tuple]]:
    """Run one statement on its own cursor, in a read-only transaction on the read-only database."""
    cursor = con.cursor()
    try:
        cursor.execute("BEGIN TRANSACTION READ ONLY")
        cursor.execute(sql)
        columns = [d[0] for d in cursor.description]
        if len(columns) > MAX_COLUMNS:
            raise ValueError(f"The result has {len(columns)} columns; select at most {MAX_COLUMNS}.")
        rows = cursor.fetchmany(limit)
    finally:
        cursor.close()  # and with it the transaction
    return columns, rows


def run_select(con: duckdb.DuckDBPyConnection, sql: str) -> str:
    """Check that sql is exactly one SELECT, run it and format the first rows, within MAX_ROWS and MAX_REPLY."""
    try:
        statements = con.extract_statements(sql)
    except duckdb.Error as e:
        raise ValueError(f"The SQL does not parse: {e}") from None
    if len(statements) != 1:
        raise ValueError(f"Send exactly one statement; this text has {len(statements)}.")
    if statements[0].type != duckdb.StatementType.SELECT:
        raise ValueError(f"Only SELECT (or WITH ... SELECT) is allowed: the database is read-only. "
                         f"This statement is {statements[0].type.name}.")
    try:
        columns, rows = _query(con, sql, MAX_ROWS + 1)
    except duckdb.Error as e:
        raise ValueError(f"{type(e).__name__}: {e}") from None
    text = _table(columns, [])
    shown = 0
    for row in rows[:MAX_ROWS]:
        line = _line(row)
        if len(text) + 1 + len(line) > MAX_REPLY:
            break
        text += "\n" + line
        shown += 1
    if shown < min(len(rows), MAX_ROWS):
        note = (f"first {shown} rows shown: a reply holds at most {MAX_REPLY:,} characters; select fewer columns, "
                "aggregate or add LIMIT")
    elif len(rows) > MAX_ROWS:
        note = f"first {MAX_ROWS} rows shown; aggregate, filter or add LIMIT for the rest"
    else:
        note = f"{len(rows)} row{'s' if len(rows) != 1 else ''}"
    return f"{text}\n\n({note})"


def table_list(con: duckdb.DuckDBPyConnection) -> str:
    rows = []
    for name, (relative, meaning) in TABLES.items():
        n = con.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
        rows.append((name, n, relative or "src/ingest/parks.py", meaning))
    return _table(["table", "rows", "source", "meaning"], rows)


def table_description(con: duckdb.DuckDBPyConnection, table: str) -> str:
    name = table.strip().lower()
    if name not in TABLES:
        raise ValueError(f"Unknown table {table!r}. Tables: {', '.join(TABLES)}.")
    columns = con.execute(f"DESCRIBE {name}").fetchall()
    n = con.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
    head_columns, head = _query(con, f"SELECT * FROM {name} LIMIT {PREVIEW_ROWS}", PREVIEW_ROWS)
    relative, meaning = TABLES[name]
    return (f"{name}: {n} rows, from {relative or 'src/ingest/parks.py'}\n{meaning}\n\n"
            f"{_table(['column', 'type'], [(c[0], c[1]) for c in columns])}\n\n"
            f"First {len(head)} rows:\n{_table(head_columns, head)}")


def serve_worker(database: Path) -> None:
    """The worker process (--worker): open the database, then answer one JSON request per line of stdin.

    Replies go out one JSON line each on the original stdout; anything else written to stdout goes to stderr. The
    worker ends at once when the server closes its stdin, or exits, even in the middle of a query; and a request that
    runs well past the server's timeout ends it too, in case the server cannot.
    """
    replies = os.fdopen(os.dup(1), "w")
    os.dup2(2, 1)
    sys.stdout = sys.stderr
    con = connect(database)
    handlers = {"list": lambda _: table_list(con),
                "describe": lambda table: table_description(con, table),
                "sql": lambda sql: run_select(con, sql)}
    requests: queue.Queue[str] = queue.Queue()

    def read_requests() -> None:
        for line in sys.stdin:
            requests.put(line)
        os._exit(0)

    threading.Thread(target=read_requests, daemon=True).start()
    replies.write(json.dumps(["ready", ""]) + "\n")
    replies.flush()
    while True:
        kind, argument = json.loads(requests.get())
        guard = threading.Timer(TIMEOUT_SECONDS + 10, os._exit, (1,))
        guard.daemon = True
        guard.start()
        try:
            reply = ["ok", handlers[kind](argument)]
        except ValueError as e:
            reply = ["error", str(e)]
        except Exception as e:  # noqa: BLE001  (any other failure goes back to the client as text)
            reply = ["error", f"{type(e).__name__}: {e}"]
        replies.write(json.dumps(reply) + "\n")  # ASCII: json.dumps escapes everything else
        replies.flush()
        guard.cancel()


class Worker:
    """The database in a child process. A call that runs too long, or crashes DuckDB, ends only the child; the next
    call starts a new one.

    The child gets pipes of its own for stdin and stdout: the server's stdin and stdout carry the MCP protocol.
    """

    def __init__(self, database: Path) -> None:
        self.database = database
        self.process: subprocess.Popen | None = None
        self.replies: queue.Queue | None = None

    @staticmethod
    def _read(stream, replies: queue.Queue) -> None:
        for line in stream:
            replies.put(json.loads(line))
        replies.put(None)  # the worker has ended

    def _reply(self, timeout: float) -> list | str | None:
        try:
            return self.replies.get(timeout=timeout)
        except queue.Empty:
            return "timeout"

    def start(self) -> None:
        self.process = subprocess.Popen(
            [sys.executable, str(Path(__file__).resolve()), "--worker", str(self.database)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        self.replies = queue.Queue()
        threading.Thread(target=self._read, args=(self.process.stdout, self.replies), daemon=True).start()
        if self._reply(LOAD_SECONDS) != ["ready", ""]:
            self.stop()
            raise ValueError("The database process did not start: see the server's log.")

    def stop(self) -> None:
        if self.process is not None:
            self.process.kill()
            self.process.wait()
            try:
                self.process.stdin.close()
            except OSError:
                pass  # the pipe broke with the process
        self.process = self.replies = None

    def ask(self, kind: str, argument: str = "") -> str:
        with LOCK:
            if self.process is None or self.process.poll() is not None:
                self.stop()
                self.start()
            try:
                self.process.stdin.write(json.dumps([kind, argument]) + "\n")
                self.process.stdin.flush()
                reply = self._reply(TIMEOUT_SECONDS)
            except OSError:
                reply = None
            if reply == "timeout":
                self.stop()
                raise ValueError(f"The query ran longer than {TIMEOUT_SECONDS:g} s and was stopped. Aggregate first, "
                                 "or add a filter.")
            if reply is None:
                self.stop()
                raise ValueError("The query crashed the database process; the next call starts a new one. Try a "
                                 "simpler query.")
        status, answer = reply
        if status == "error":
            raise ValueError(answer)
        return answer


LOCK = threading.Lock()
WORKER: Worker | None = None  # set when the server starts
# FastMCP's settings would also read a .env file in the working directory: the repository's holds credentials
Settings.model_config["env_file"] = None
mcp = FastMCP("nps-tourism", instructions=INSTRUCTIONS, log_level="WARNING")
READ_ONLY = ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False)


@mcp.tool(annotations=READ_ONLY)
def list_tables() -> str:
    """List every table with its row count, source file and meaning. Call this first."""
    return WORKER.ask("list")


@mcp.tool(annotations=READ_ONLY)
def describe_table(table: str) -> str:
    """Show the columns and types of one table, its meaning and its first rows."""
    return WORKER.ask("describe", table)


@mcp.tool(annotations=READ_ONLY)
def run_sql(sql: str) -> str:
    """Run one read-only SELECT (DuckDB SQL, WITH allowed) on the tables of list_tables.
    At most 200 rows and 100 columns come back: aggregate or add LIMIT for big results."""
    return WORKER.ask("sql", sql)


def check() -> None:
    """Load every table, print its rows and make sure run_sql refuses a file read and two kinds of write."""
    with tempfile.TemporaryDirectory(prefix="nps-mcp-") as directory:
        database = Path(directory) / "nps.duckdb"
        build(database)
        con = connect(database)
        for name in TABLES:
            n = con.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
            if n == 0:
                raise SystemExit(f"{name}: 0 rows")
            print(f"{name:<28} {n:>7,}")
        this_file = (ROOT / "src" / "mcp_server.py").as_posix()
        delete = "WITH d AS (DELETE FROM parks RETURNING *) SELECT COUNT(*) FROM d"
        for sql, reason in ((f"SELECT length(content) FROM read_text('{this_file}')", "disabled by configuration"),
                            (delete, "read-only mode"),
                            (f"SELECT * FROM json_execute_serialized_sql(json_serialize_sql('{delete}'))",
                             "unsuccessful query result")):
            try:
                run_select(con, sql)
            except ValueError as e:
                if reason not in str(e):
                    raise SystemExit(f"refused for another reason: {sql}\n{e}") from None
            else:
                raise SystemExit(f"not refused: {sql}")
        if con.execute("SELECT COUNT(*) FROM parks").fetchone()[0] != len(PARKS):
            raise SystemExit("parks changed")
        con.close()
    print(f"mcp server OK: {len(TABLES)} tables loaded, file access off, writes refused")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--check", action="store_true", help="load every table, print the row counts and exit")
    parser.add_argument("--worker", metavar="DATABASE", help=argparse.SUPPRESS)  # started by Worker
    args = parser.parse_args()
    if args.check:
        check()
    elif args.worker:
        serve_worker(Path(args.worker))
    else:
        directory = Path(tempfile.mkdtemp(prefix="nps-mcp-"))
        try:
            build(directory / "nps.duckdb")
            WORKER = Worker(directory / "nps.duckdb")
            WORKER.start()  # open the database before the first call
            mcp.run()  # stdio: stdout carries the protocol, logs go to stderr
        finally:
            if WORKER is not None:
                WORKER.stop()
            shutil.rmtree(directory, ignore_errors=True)
