"""Offline checks of the AI/BI dashboard in databricks/dashboard/ (no Databricks, no private data).

Modes:
  structure  The committed nps_tourism.lvdash.json equals a fresh build of its sources (src/dashboard_build.py),
             passes validate() (rules S1-S4, S6, S7, M1, F1), and each dataset passes the SQL rules below
             (sqlglot). Then a fault is planted for each rule, and each must be caught.
  compare    The ten dataset results, the CSV files of notebook 12_dashboard_check (a folder or dashboard.zip),
             against the committed files and recorded totals (src/dashboard_results.py). --selftest builds the
             results the committed files imply, checks that they pass, and plants faults that must be caught;
             then runs notebook 12 on a stand-in for Spark that returns those results (it must write the ten
             files and the zip, and stop before writing when a result is wrong).

  uv run --no-project --python 3.12 --with sqlglot==30.37.0 python -I tests/check_dashboard.py structure
  uv run --no-project --python 3.12 --with pandas==2.2.3 python -I tests/check_dashboard.py compare --selftest
  uv run --no-project --python 3.12 --with pandas==2.2.3 python -I tests/check_dashboard.py compare --results <folder or zip>

SQL rules (sqlglot, Databricks dialect):
  Q1 one statement: a SELECT, or a set operation of SELECTs, not in parentheses
  Q2 every table named with a schema is workspace.nps_tourism.<one of the 13 star tables>, or one of the two
     per-park result tables of the run-once forecast tests, a2_forecast_summary (06) and news_forecast_summary (08)
     (any letter case)
  Q3 every table named without a schema is a CTE of the query
  Q4 no row-level result. A scope reads reservation rows when it reads fact_reservation, or a CTE, subquery or
     LATERAL subquery that returns them. Such a scope must aggregate:
     - with a GROUP BY that uses no row-level column and no per-row function (uuid(), rand(),
       monotonically_increasing_id(), ROW_NUMBER, RANK). GROUP BY 1 (also inside ROLLUP, CUBE or GROUPING SETS),
       GROUP BY ALL and GROUP BY <alias> are resolved to the projections they name; GROUP BY ALL with a * is row
       level;
     - or with no GROUP BY: at least one aggregate and every column inside one, or SELECT DISTINCT on no row-level
       column.
     A window aggregate (also under IGNORE NULLS, FILTER or WITHIN GROUP) does not count. An aggregate that returns
     the values (COLLECT_LIST, COLLECT_SET, ARRAY_AGG, STRING_AGG, APPROX_TOP_K) is row level, and so is a later
     scope that uses what it returned. An output that passes a row-level column on unchanged (reservation_key AS k,
     through CAST, COALESCE with a constant or adding a constant), or a per-row function over reservation rows,
     counts as a row-level column in the scopes that read it: under a column list (WITH r(k) AS ...), through
     SELECT * and through LATERAL VIEW too. A subquery in the SELECT list that returns reservation rows makes its
     scope row level. So do a PIVOT over reservation rows (it groups on every column it does not use), a set
     operation with a branch of reservation rows (EXCEPT and INTERSECT included), and EXISTS or IN over reservation
     rows in the SELECT list.
     Q4 reads the SQL text: other expressions of a row-level column (FLOOR(lead_days / 30), a time zone conversion)
     are derived values that a GROUP BY may use. That each result is an aggregate is also checked on the data:
     notebook 12 and compare bound the rows of each result and compare it with the committed files and totals.
  Q5 no output column is a row-level column (ROW_LEVEL_COLUMNS of 11_queries)
  Q6 no SELECT * in the outer query
  S5 the output columns are the columns declared in DATASETS of src/dashboard_build.py, in order
Exit code 0 when the mode succeeds, 1 otherwise.
"""

import argparse
import copy
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
import dashboard_build as db  # noqa: E402

# The tables of 09_star_schema and 10_detail_star (STAR_TABLES of databricks/notebooks/11_queries.py)
STAR_TABLES = {
    "dim_park", "dim_month", "fact_park_month", "fact_park_month_reservations", "fact_month_gkg",
    "fact_park_month_news", "dim_date", "dim_time_of_day", "dim_facility", "fact_reservation", "fact_news_match",
    "fact_gkg_file", "fact_park_day",
}
# The summaries written by the run-once tests 06_forecast_test and 08_news_test: one row per check x measure x park
TEST_TABLES = {"a2_forecast_summary", "news_forecast_summary"}
ROW_LEVEL_TABLE = "fact_reservation"


# ---------------------------------------------------------------- SQL rules

# sqlglot classes of the aggregates that return the values themselves: COLLECT_LIST and ARRAY_AGG are ArrayAgg,
# COLLECT_SET is ArrayUniqueAgg, STRING_AGG and LISTAGG are GroupConcat, APPROX_TOP_K returns the most frequent values
COLLECTING = {"ArrayAgg", "ArrayUniqueAgg", "ArrayConcatAgg", "ArrayUnionAgg", "GroupConcat", "ApproxTopK"}
# Functions that give each row its own value (sqlglot classes, and names sqlglot leaves as anonymous functions)
PER_ROW_CLASSES = {"Uuid", "Rand", "Randn", "RowNumber", "Rank", "DenseRank"}
PER_ROW_NAMES = {"monotonically_increasing_id", "uuid", "rand", "randn", "random"}


def window_function(agg) -> bool:
    """True when the aggregate is the function of a window, COUNT(*) OVER (...), also under IGNORE NULLS, RESPECT
    NULLS, FILTER or WITHIN GROUP; an aggregate inside that function, the COUNT(*) of SUM(COUNT(*)) OVER (), is not."""
    from sqlglot import exp
    node = agg
    while (isinstance(node.parent, (exp.IgnoreNulls, exp.RespectNulls, exp.Filter, exp.WithinGroup))
           and node.arg_key == "this"):
        node = node.parent
    return isinstance(node.parent, exp.Window) and node.arg_key == "this"


def own_aggregates(select, node) -> list:
    """The aggregates under node that belong to this SELECT (not to a subquery inside it)."""
    from sqlglot import exp
    return [a for a in node.find_all(exp.AggFunc) if a.find_ancestor(exp.Select) is select]


def free_columns(select, node) -> list:
    """The columns under node outside every aggregate of this SELECT; a column of a window aggregate is outside,
    and so is a column in the FILTER or WITHIN GROUP of one."""
    from sqlglot import exp
    out = []
    for col in node.find_all(exp.Column):
        parent, inside = col.parent, False
        while parent is not None and parent is not select:
            if isinstance(parent, (exp.Filter, exp.WithinGroup)) and isinstance(parent.this, exp.AggFunc):
                inside = not window_function(parent.this)
                break
            if isinstance(parent, exp.AggFunc):
                inside = not window_function(parent)
                break
            parent = parent.parent
        if not inside:
            out.append(col)
    return out


def per_row(node) -> bool:
    """True when node calls a function that gives each row its own value: uuid(), rand(),
    monotonically_increasing_id(), ROW_NUMBER, RANK, DENSE_RANK."""
    from sqlglot import exp
    return any(type(n).__name__ in PER_ROW_CLASSES or (isinstance(n, exp.Anonymous) and n.name.lower() in PER_ROW_NAMES)
               for n in node.walk())


def passed_on(node):
    """The column a projection passes on unchanged, or None: the column itself, or through parentheses, CAST or
    TRY_CAST, COALESCE with constant fallbacks, or adding or subtracting a constant. Any other expression of a column
    (FLOOR(lead_days / 30), a time zone conversion) is derived."""
    from sqlglot import exp
    constant = (exp.Literal, exp.Neg, exp.Null)
    while True:
        if isinstance(node, (exp.Alias, exp.Paren, exp.Cast)):  # TryCast is a Cast
            node = node.this
        elif isinstance(node, exp.Coalesce) and all(isinstance(e, constant) for e in node.expressions):
            node = node.this
        elif isinstance(node, (exp.Add, exp.Sub)) and isinstance(node.expression, constant):
            node = node.this
        elif isinstance(node, exp.Add) and isinstance(node.this, constant):
            node = node.expression
        else:
            return node if isinstance(node, exp.Column) and not node.is_star else None


def grouped_on(select) -> list:
    """What the GROUP BY groups on, as Databricks resolves it: the clause itself; the projection that an ordinal names
    (GROUP BY 1, also inside ROLLUP, CUBE or GROUPING SETS); the projection an alias names, followed through an alias
    of an alias; and for GROUP BY ALL every projection without an aggregate."""
    from sqlglot import exp
    group = select.args["group"]
    projections = select.expressions
    aliases = {p.alias.lower(): p.this for p in projections if isinstance(p, exp.Alias)}
    out = [group]
    if group.args.get("all"):
        out += [p for p in projections if all(window_function(a) for a in own_aggregates(select, p))]
    for literal in group.find_all(exp.Literal):
        node = literal
        while isinstance(node.parent, (exp.Paren, exp.Tuple, exp.Rollup, exp.Cube, exp.GroupingSets)):
            node = node.parent
        if node.parent is group and literal.is_int and 1 <= int(literal.name) <= len(projections):
            out.append(projections[int(literal.name) - 1])
    seen, i = set(), 0
    while i < len(out):
        for col in out[i].find_all(exp.Column):
            name = col.name.lower()
            if not col.table and name in aliases and name not in seen:
                seen.add(name)
                out.append(aliases[name])
        i += 1
    return out


def aggregates(select, row_names: set) -> bool:
    """For a scope that reads reservation rows: no aggregate that returns the values, and a GROUP BY on no column
    named in row_names and no per-row function (GROUP BY ALL with a * groups on every column), or no GROUP BY and
    either at least one aggregate with every column inside one, or SELECT DISTINCT on no such column."""
    from sqlglot import exp
    projections = select.expressions
    if any(type(a).__name__ in COLLECTING for p in projections for a in own_aggregates(select, p)):
        return False
    star = any(p.unalias().is_star for p in projections)
    if select.args.get("group"):
        if select.args["group"].args.get("all") and star:
            return False
        return not any(per_row(e) or any(c.name.lower() in row_names for c in e.find_all(exp.Column))
                       for e in grouped_on(select))
    free = [c for p in projections for c in free_columns(select, p)]
    if select.args.get("distinct"):
        if not star and not any(per_row(p) for p in projections) and not any(c.name.lower() in row_names for c in free):
            return True
    return not free and any(not window_function(a) for p in projections for a in own_aggregates(select, p))


def output_names(scope) -> list:
    """The output column names of a scope, lower case. A column list renames them: WITH r(k) AS (...),
    (SELECT ...) AS x(k), LATERAL (...) AS x(k), LATERAL VIEW explode(...) t AS v."""
    from sqlglot import exp
    expression = scope.expression
    holder = expression if isinstance(expression, exp.Lateral) else expression.parent
    alias = holder.args.get("alias") if isinstance(holder, (exp.CTE, exp.Subquery, exp.Lateral)) else None
    if alias is not None and alias.columns:
        return [c.name.lower() for c in alias.columns]
    if isinstance(expression, exp.Lateral):
        inner = expression.this
        return [n.lower() for n in inner.named_selects] if isinstance(inner, exp.Subquery) else []
    return [n.lower() for n in expression.named_selects]


def row_level_result(tree) -> bool:
    """Rule Q4 on a parsed query: True when the outer query returns reservation rows (see the module docstring).

    Scopes come children first, so each source is decided before the scope that reads it. For each scope it keeps:
    whether it returns reservation rows; the places and names of its outputs that carry a row-level column (passed
    on unchanged, see passed_on, or a per-row function over reservation rows); and those that carry values an
    aggregate returned (COLLECT_LIST and the like). selected_sources holds the tables, CTEs, subqueries and LATERALs
    of the scope's own FROM and JOINs (sources would also hold every CTE in reach)."""
    from sqlglot import exp
    from sqlglot.optimizer.scope import Scope, traverse_scope

    info, root = {}, None

    def keep(scope, row_level, names, carried, collected, extra_carried=(), extra_collected=()):
        info[id(scope)] = {"row_level": row_level, "carried_at": carried, "collected_at": collected,
                           "carried": {names[i] for i in carried if i < len(names)} | set(extra_carried),
                           "collected": {names[i] for i in collected if i < len(names)} | set(extra_collected)}

    for scope in traverse_scope(tree):
        root = scope
        expression, names = scope.expression, output_names(scope)
        if isinstance(expression, exp.SetOperation):
            parts = [info[id(s)] for s in scope.set_operation_scopes]
        elif not isinstance(expression, exp.Select):
            # a LATERAL subquery or another table-valued scope: what its subqueries return. A generator such as
            # LATERAL VIEW explode(...) has none; the SELECT that reads it decides it (below).
            parts = [info[id(s)] for s in scope.subquery_scopes]
        else:
            parts = None
        if parts is not None:
            keep(scope, any(p["row_level"] for p in parts), names,
                 set().union(*(p["carried_at"] for p in parts)), set().union(*(p["collected_at"] for p in parts)),
                 set().union(*(p["carried"] for p in parts)), set().union(*(p["collected"] for p in parts)))
            continue

        select = expression
        reads, row_names, collected_in, generators = False, set(db.ROW_LEVEL_COLUMNS), set(), []
        pivoted = False  # a PIVOT groups on every column it does not use, so over reservation rows it is row level
        for node, source in scope.selected_sources.values():
            if isinstance(source, exp.Table):
                if source.name.lower() == ROW_LEVEL_TABLE:
                    reads = True
                    pivoted |= bool(node.args.get("pivots"))
                    alias = source.args.get("alias")
                    if alias is not None and alias.columns:  # FROM fact_reservation AS f(k, ...) renames its columns
                        row_names |= {c.name.lower() for c in alias.columns}
            elif isinstance(source, Scope):
                if isinstance(source.expression, exp.Lateral) and not isinstance(source.expression.this, exp.Subquery):
                    generators.append(source)
                    continue
                reads |= info[id(source)]["row_level"]
                pivoted |= info[id(source)]["row_level"] and bool(node.args.get("pivots"))
                row_names |= info[id(source)]["carried"]
                collected_in |= info[id(source)]["collected"]
        for source in generators:  # LATERAL VIEW explode(...) over a row-level or collected column
            used = {c.name.lower() for c in source.expression.this.find_all(exp.Column)}
            if used & row_names:
                row_names |= set(output_names(source))
            if used & collected_in:
                collected_in |= set(output_names(source))
                reads = True

        projections = select.expressions
        carried = {i for i, p in enumerate(projections)
                   if (passed_on(p) is not None and passed_on(p).name.lower() in row_names) or (reads and per_row(p))}
        collected = {i for i, p in enumerate(projections)
                     if any(type(a).__name__ in COLLECTING for a in own_aggregates(select, p))
                     or any(c.name.lower() in collected_in for c in p.find_all(exp.Column))}
        extra = set()
        if any(p.unalias().is_star for p in projections):
            # SELECT * passes every name on; under a column list, WITH b(k) AS (SELECT * ...), every new name
            extra = row_names - db.ROW_LEVEL_COLUMNS
            if names != [n.lower() for n in select.named_selects] and (reads or extra):
                extra |= set(names)
        uses_collected = any(c.name.lower() in collected_in for p in projections for c in p.find_all(exp.Column))
        in_projections = {id(n) for p in projections for n in p.walk()}
        scalar = any(info[id(s)]["row_level"] and id(s.expression) in in_projections for s in scope.subquery_scopes)
        row_level = uses_collected or scalar or pivoted or (reads and not aggregates(select, row_names))
        keep(scope, row_level, names, carried, collected, extra,
             collected_in if any(p.unalias().is_star for p in projections) else ())
    return root is not None and info[id(root)]["row_level"]


def sql_problems(name: str, text: str, columns: tuple) -> tuple:
    """The problems of one dataset text under rules Q1-Q6 and S5, and the tables it reads."""
    import sqlglot
    from sqlglot import exp
    from sqlglot.optimizer.scope import traverse_scope

    try:
        statements = [s for s in sqlglot.parse(text, read="databricks") if s is not None]
    except sqlglot.errors.ParseError as e:
        return [f"Q1: {name} does not parse: {str(e).splitlines()[0]}"], []
    if len(statements) != 1:
        return [f"Q1: {name} has {len(statements)} statements"], []
    tree = statements[0]
    if not isinstance(tree, (exp.Select, exp.SetOperation)):
        return [f"Q1: {name} is not a SELECT or a set operation of SELECTs (a query in parentheses, VALUES or "
                f"another statement)"], []
    problems = []
    ctes = {cte.alias.lower() for cte in tree.find_all(exp.CTE)}
    tables = set()
    for table in tree.find_all(exp.Table):  # names compared in lower case, as Databricks resolves them
        if table.args.get("db") or table.args.get("catalog"):
            if (table.catalog.lower() != "workspace" or table.db.lower() != "nps_tourism"
                    or table.name.lower() not in STAR_TABLES | TEST_TABLES):
                problems.append(f"Q2: {name} reads {table.sql('databricks')}, neither a star table nor a forecast "
                                f"test summary of workspace.nps_tourism")
            tables.add(table.name.lower())
        elif table.name.lower() not in ctes:
            problems.append(f"Q3: {name} reads {table.name}, neither named in full nor a CTE")

    if row_level_result(tree):
        problems.append(f"Q4: {name} returns rows of {ROW_LEVEL_TABLE} without aggregating them")

    outputs = tuple(tree.named_selects)
    if outputs != tuple(columns):
        problems.append(f"S5: {name} returns {list(outputs)}, declared {list(columns)}")
    row_cols = sorted({c.lower() for c in outputs} & db.ROW_LEVEL_COLUMNS)
    if row_cols:
        problems.append(f"Q5: {name} returns row-level columns {row_cols}")
    outer = [tree] if not isinstance(tree, exp.SetOperation) else list(_branches(tree))
    if any(isinstance(s, exp.Select) and s.is_star for s in outer):
        problems.append(f"Q6: {name} has SELECT * in the outer query")
    return problems, sorted(tables)


def _branches(node):
    from sqlglot import exp
    if isinstance(node, exp.SetOperation):
        yield from _branches(node.left)
        yield from _branches(node.right)
    else:
        yield node


# ---------------------------------------------------------------- planted faults

def find_widget(dashboard: dict, name: str) -> dict:
    for page in dashboard["pages"]:
        for item in page["layout"]:
            if item["widget"]["name"] == name:
                return item
    raise KeyError(name)


def plant_file_faults(good: dict) -> list:
    """(label, text a problem must contain, change) for validate()."""
    def edit(fn):
        def run():
            d = copy.deepcopy(good)
            fn(d)
            return d
        return run

    def widget(d, name):
        return find_widget(d, name)["widget"]

    return [
        ("the pages key is missing", "S1:", edit(lambda d: d.pop("pages"))),
        ("a text widget that also has a chart spec and query", "S4:",
         edit(lambda d: widget(d, "t_title").update(spec=copy.deepcopy(widget(d, "c_res")["spec"]),
                                                     queries=copy.deepcopy(widget(d, "c_res")["queries"])))),
        ("a chart without a query", "S4:", edit(lambda d: widget(d, "l_nights").update(queries=[]))),
        ("a widget type of no official example, without a query", "S4:",
         edit(lambda d: widget(d, "l_nights").update(queries=[]) or widget(d, "l_nights")["spec"].update(
             widgetType="area"))),
        ("a widget reads a dataset that is not in the file", "S3:",
         edit(lambda d: widget(d, "c_res")["queries"][0]["query"].update(datasetName="heft_old"))),
        ("a widget uses a column the dataset does not return", "S4:",
         edit(lambda d: widget(d, "c_res")["queries"][0]["query"]["fields"][0].update(
             expression="SUM(`reservation_count`)"))),
        ("a chart encodes a field its query does not have", "S4:",
         edit(lambda d: widget(d, "l_nights")["spec"]["encodings"]["y"].update(fieldName="sum(nights)"))),
        ("a table hides a column the dataset does not have", "S4:",
         edit(lambda d: widget(d, "tb_q03")["spec"]["invisibleColumns"][0].update(name="busiest_minute"))),
        ("two widgets overlap", "overlap at", edit(lambda d: find_widget(d, "c_rec")["position"].update(x=1))),
        ("a widget is wider than the grid", "is outside the 6-column grid",
         edit(lambda d: find_widget(d, "c_files")["position"].update(width=3))),
        ("an event line on a bar chart", "S4: widget b_hour has an annotation",
         edit(lambda d: widget(d, "b_hour")["spec"].update(
             annotations=copy.deepcopy(widget(d, "l_visits")["spec"]["annotations"])))),
        ("an event line at a date without its time", "S4: widget l_visits has an annotation",
         edit(lambda d: widget(d, "l_visits")["spec"]["annotations"][0]["encodings"]["x"].update(
             dataValue="2020-03-01"))),
        ("an event line without a label", "S4: widget l_nights has an annotation",
         edit(lambda d: widget(d, "l_nights")["spec"]["annotations"][0]["encodings"].pop("label"))),
        ("a field name twice in a query", "more than once in query",
         edit(lambda d: widget(d, "b_heldout")["queries"][0]["query"]["fields"].append(
             {"expression": "`signal`", "name": "signal"}))),
        ("a widget name repeats", "S6:", edit(lambda d: widget(d, "c_rec").update(name="c_res"))),
        ("an e-mail address in a text", "S7:",
         edit(lambda d: widget(d, "t_title")["multilineTextboxSpec"]["lines"].append("contact: someone@example.org\n"))),
        ("a warehouse_id key", "S7:", edit(lambda d: widget(d, "c_res")["spec"].update(warehouse_id="x"))),
        ("a 16-hex id in a description", "S7:",
         edit(lambda d: widget(d, "c_res")["spec"]["frame"].update(description="warehouse 0123456789abcdef"))),
        ("a 32-hex dashboard id in a text", "S7:",
         edit(lambda d: widget(d, "t_title")["multilineTextboxSpec"]["lines"].append(
             "dashboards/01eed0e4082a1c7e903cac7e74114376\n"))),
        # hour_pt is a column of the first bound dataset (hour_of_day_pt), so only the encoding rule can fire
        ("a filter query without the field its encoding names", "encodes park_code (fields), not a field of",
         edit(lambda d: widget(d, "f_park")["queries"][0]["query"].update(
             fields=[{"expression": "`hour_pt`", "name": "hour_pt"}]))),
        ("an extra encoding on a field its query does not have", "S4:",
         edit(lambda d: widget(d, "s_q02")["spec"]["encodings"].update(size={"fieldName": "nope"}))),
        ("a counter with one value per row", "S4:",
         edit(lambda d: widget(d, "c_res")["queries"][0]["query"].update(disaggregated=True))),
        ("a widget type the helpers do not make", "S4:",
         edit(lambda d: widget(d, "b_hour")["spec"].update(widgetType="bars"))),
        ("a workspace path in a description", "S7:",
         edit(lambda d: widget(d, "c_res")["spec"]["frame"].update(description="see /Workspace/Users/x"))),
        ("a dataset text differs from its file", "M1: dataset heft differs",
         edit(lambda d: d["datasets"][0]["queryLines"].append("\nLIMIT 10"))),
        ("a second statement after a ';'", "has a ';'",
         edit(lambda d: d["datasets"][0]["queryLines"].append(";\nSELECT 1 AS reservations"))),
        ("a :parameter marker", "parameter marker",
         edit(lambda d: d["datasets"][3]["queryLines"].append("\n  AND p.park_code = :park"))),
        ("a dataset is missing", "S2:", edit(lambda d: d["datasets"].pop(1))),
        ("the filter binds one dataset fewer", "F1:",
         edit(lambda d: widget(d, "f_park")["queries"].pop())),
        ("a filter query name that is not the generated one", "F1:",
         edit(lambda d: widget(d, "f_park")["queries"][0].update(name="dashboards/x/datasets/y_park_code"))),
        ("a page that is not a 6-column canvas", "S6:", edit(lambda d: d["pages"][0].update(layoutVersion="GRID_V1"))),
    ]


SQL_FAULTS = [
    # (label, rule, SQL, declared columns)
    ("two statements", "Q1:", "SELECT 1 AS a; SELECT 2 AS a", ("a",)),
    ("a Silver table", "Q2:", "SELECT COUNT(*) AS n FROM workspace.nps_tourism.silver_reservations", ("n",)),
    ("a table of another schema", "Q2:", "SELECT COUNT(*) AS n FROM workspace.default.dim_park", ("n",)),
    ("the monthly output of a forecast test", "Q2:",
     "SELECT COUNT(*) AS n FROM workspace.nps_tourism.a2_forecast_monthly", ("n",)),
    ("a forecast summary of another schema", "Q2:",
     "SELECT COUNT(*) AS n FROM workspace.default.a2_forecast_summary", ("n",)),
    ("a table without its schema", "Q3:", "SELECT COUNT(*) AS n FROM fact_reservation", ("n",)),
    ("reservation rows through a CTE", "Q4:",
     "WITH r AS (SELECT park_key, family FROM workspace.nps_tourism.fact_reservation) SELECT park_key AS p FROM r",
     ("p",)),
    ("reservation rows with a window count", "Q4:",
     "SELECT park_key AS p, COUNT(*) OVER (PARTITION BY park_key) AS n FROM workspace.nps_tourism.fact_reservation",
     ("p", "n")),
    ("reservation rows with only a window aggregate", "Q4:",
     "SELECT COUNT(*) OVER () AS n FROM workspace.nps_tourism.fact_reservation", ("n",)),
    ("a reservation value in a scalar subquery", "Q4:",
     "SELECT (SELECT total_paid FROM workspace.nps_tourism.fact_reservation LIMIT 1) AS x", ("x",)),
    ("GROUP BY a row-level key under another name", "Q4:",
     "SELECT reservation_key AS k, COUNT(*) AS n FROM workspace.nps_tourism.fact_reservation GROUP BY reservation_key",
     ("k", "n")),
    ("reservation rows through a subquery", "Q4:",
     "SELECT x.park_key AS p FROM (SELECT park_key FROM workspace.nps_tourism.fact_reservation) AS x", ("p",)),
    ("reservation rows in one branch of a UNION", "Q4:",
     "SELECT COUNT(*) AS p FROM workspace.nps_tourism.dim_park UNION ALL "
     "SELECT park_key FROM workspace.nps_tourism.fact_reservation", ("p",)),
    ("GROUP BY an ordinal that names a row-level key", "Q4:",
     "SELECT reservation_key AS k, COUNT(*) AS n FROM workspace.nps_tourism.fact_reservation GROUP BY 1", ("k", "n")),
    ("GROUP BY ALL with a row-level key", "Q4:",
     "SELECT reservation_key AS k, COUNT(*) AS n FROM workspace.nps_tourism.fact_reservation GROUP BY ALL",
     ("k", "n")),
    ("GROUP BY the alias of a row-level key", "Q4:",
     "SELECT reservation_key AS k, COUNT(*) AS n FROM workspace.nps_tourism.fact_reservation GROUP BY k", ("k", "n")),
    ("GROUP BY a row-level key renamed in a CTE", "Q4:",
     "WITH r AS (SELECT reservation_key AS k FROM workspace.nps_tourism.fact_reservation) "
     "SELECT k, COUNT(*) AS n FROM r GROUP BY k", ("k", "n")),
    ("GROUP BY a row-level key renamed by a CTE column list", "Q4:",
     "WITH r(k) AS (SELECT reservation_key FROM workspace.nps_tourism.fact_reservation) "
     "SELECT k, COUNT(*) AS n FROM r GROUP BY k", ("k", "n")),
    ("amounts collected per park with COLLECT_LIST", "Q4:",
     "SELECT park_key AS p, COLLECT_LIST(total_paid) AS l FROM workspace.nps_tourism.fact_reservation "
     "GROUP BY park_key", ("p", "l")),
    ("amounts collected with ARRAY_AGG", "Q4:",
     "SELECT ARRAY_AGG(total_paid) AS l FROM workspace.nps_tourism.fact_reservation", ("l",)),
    ("reservation rows with a window under IGNORE NULLS", "Q4:",
     "SELECT FIRST_VALUE(total_paid) IGNORE NULLS OVER (PARTITION BY park_key) AS v "
     "FROM workspace.nps_tourism.fact_reservation", ("v",)),
    ("the outer query in parentheses", "Q1:",
     "(SELECT reservation_key AS k, total_paid AS amt FROM workspace.nps_tourism.fact_reservation)", ("k", "amt")),
    ("fact_reservation in upper case", "Q4:",
     "SELECT reservation_key AS k FROM workspace.nps_tourism.FACT_RESERVATION", ("k",)),
    ("reservation rows through a LATERAL subquery", "Q4:",
     "SELECT p.park_code, x.amt FROM workspace.nps_tourism.dim_park AS p, LATERAL (SELECT f.total_paid AS amt "
     "FROM workspace.nps_tourism.fact_reservation AS f WHERE f.park_key = p.park_key) AS x", ("park_code", "amt")),
    ("GROUP BY ROLLUP(1) on a row-level key", "Q4:",
     "SELECT reservation_key AS k, COUNT(*) AS n FROM workspace.nps_tourism.fact_reservation GROUP BY ROLLUP(1)",
     ("k", "n")),
    ("GROUP BY an alias of an alias of a row-level key", "Q4:",
     "SELECT reservation_key AS k, k AS k2, COUNT(*) AS n FROM workspace.nps_tourism.fact_reservation GROUP BY k2",
     ("k", "k2", "n")),
    ("a row-level key passed on through CAST in a CTE", "Q4:",
     "WITH r AS (SELECT CAST(reservation_key AS STRING) AS reservation_id FROM workspace.nps_tourism.fact_reservation) "
     "SELECT reservation_id, COUNT(*) AS n FROM r GROUP BY reservation_id", ("reservation_id", "n")),
    ("a row-level key passed on through COALESCE in a CTE", "Q4:",
     "WITH r AS (SELECT COALESCE(reservation_key, -1) AS k FROM workspace.nps_tourism.fact_reservation) "
     "SELECT k, COUNT(*) AS n FROM r GROUP BY k", ("k", "n")),
    ("a row-level key renamed by a column list over SELECT *", "Q4:",
     "WITH a AS (SELECT reservation_key FROM workspace.nps_tourism.fact_reservation), b(k) AS (SELECT * FROM a) "
     "SELECT k, COUNT(*) AS n FROM b GROUP BY k", ("k", "n")),
    ("columns renamed by a column list on fact_reservation", "Q4:",
     "SELECT f.k AS id, COUNT(*) AS n FROM workspace.nps_tourism.fact_reservation AS f(k, pk) GROUP BY f.k",
     ("id", "n")),
    ("a ROW_NUMBER id from a CTE", "Q4:",
     "WITH r AS (SELECT ROW_NUMBER() OVER (ORDER BY park_key) AS rn, total_paid "
     "FROM workspace.nps_tourism.fact_reservation) SELECT rn, SUM(total_paid) AS paid FROM r GROUP BY rn",
     ("rn", "paid")),
    ("GROUP BY monotonically_increasing_id()", "Q4:",
     "SELECT SUM(total_paid) AS paid FROM workspace.nps_tourism.fact_reservation "
     "GROUP BY monotonically_increasing_id()", ("paid",)),
    ("GROUP BY uuid() in a CTE", "Q4:",
     "WITH g AS (SELECT MAX(total_paid) AS amt FROM workspace.nps_tourism.fact_reservation GROUP BY uuid()) "
     "SELECT amt FROM g", ("amt",)),
    ("collected amounts taken again by MAX in a later scope", "Q4:",
     "WITH pp AS (SELECT COLLECT_LIST(total_paid) AS amounts FROM workspace.nps_tourism.fact_reservation) "
     "SELECT MAX(amounts) AS amounts FROM pp", ("amounts",)),
    ("collected keys exploded and grouped in later scopes", "Q4:",
     "WITH a AS (SELECT park_key, COLLECT_LIST(reservation_key) AS l FROM workspace.nps_tourism.fact_reservation "
     "GROUP BY park_key), e AS (SELECT EXPLODE(l) AS v FROM a) SELECT v, COUNT(*) AS n FROM e GROUP BY v",
     ("v", "n")),
    ("GROUP BY the output of a LATERAL VIEW over a row-level key", "Q4:",
     "SELECT v, COUNT(*) AS n FROM workspace.nps_tourism.fact_reservation "
     "LATERAL VIEW EXPLODE(ARRAY(reservation_key)) t AS v GROUP BY v", ("v", "n")),
    ("APPROX_TOP_K values per park", "Q4:",
     "SELECT park_key AS p, APPROX_TOP_K(total_paid, 10) AS top FROM workspace.nps_tourism.fact_reservation "
     "GROUP BY park_key", ("p", "top")),
    ("a PIVOT over reservation rows, then GROUP BY ALL", "Q4:",
     "WITH r AS (SELECT reservation_key AS k, family, total_paid FROM workspace.nps_tourism.fact_reservation) "
     "SELECT camping AS c, other AS o FROM r PIVOT (SUM(total_paid) FOR family IN ('camping' AS camping, "
     "'tour' AS other)) GROUP BY ALL", ("c", "o")),
    ("SELECT * with GROUP BY ALL over reservation rows", "Q4:",
     "WITH r AS (SELECT reservation_key AS k FROM workspace.nps_tourism.fact_reservation), "
     "g AS (SELECT *, COUNT(*) AS n FROM r GROUP BY ALL) SELECT k AS kk, n FROM g", ("kk", "n")),
    ("a row-level output column", "Q5:",
     "SELECT lead_days, COUNT(*) AS n FROM workspace.nps_tourism.fact_reservation GROUP BY lead_days",
     ("lead_days", "n")),
    ("SELECT * outside", "Q6:", "SELECT * FROM workspace.nps_tourism.dim_park", ()),
    ("output columns other than declared", "S5:",
     "SELECT park_code, COUNT(*) AS n FROM workspace.nps_tourism.dim_park GROUP BY park_code", ("park_code",)),
]

# Aggregate forms that must pass every SQL rule, so that the Q4 resolution does not reject them
SQL_PASSES = [
    # (label, SQL, declared columns)
    ("GROUP BY 1 on the park code",
     "SELECT p.park_code, COUNT(*) AS n FROM workspace.nps_tourism.fact_reservation AS r "
     "JOIN workspace.nps_tourism.dim_park AS p ON r.park_key = p.park_key GROUP BY 1", ("park_code", "n")),
    ("a window over an aggregate",
     "SELECT park_key AS p, COUNT(*) AS n, SUM(COUNT(*)) OVER () AS total "
     "FROM workspace.nps_tourism.fact_reservation GROUP BY park_key", ("p", "n", "total")),
    ("COUNT(*) with FILTER on a row-level column",
     "SELECT COUNT(*) FILTER (WHERE is_otb) AS n FROM workspace.nps_tourism.fact_reservation", ("n",)),
    ("GROUP BY ALL on a column derived in a CTE",
     "WITH r AS (SELECT park_key, FLOOR(lead_days / 30) AS lead_month FROM workspace.nps_tourism.fact_reservation) "
     "SELECT park_key AS p, lead_month, COUNT(*) AS n FROM r GROUP BY ALL", ("p", "lead_month", "n")),
    ("a percentile WITHIN GROUP with no GROUP BY",
     "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY lead_days) AS median_lead "
     "FROM workspace.nps_tourism.fact_reservation", ("median_lead",)),
    ("SELECT DISTINCT on the park code",
     "SELECT DISTINCT p.park_code FROM workspace.nps_tourism.fact_reservation AS f "
     "JOIN workspace.nps_tourism.dim_park AS p ON p.park_key = f.park_key", ("park_code",)),
    ("ROLLUP on the park code",
     "SELECT p.park_code, COUNT(*) AS n FROM workspace.nps_tourism.fact_reservation AS f "
     "JOIN workspace.nps_tourism.dim_park AS p ON p.park_key = f.park_key GROUP BY ROLLUP(p.park_code)",
     ("park_code", "n")),
    ("GROUPING SETS on park and family",
     "SELECT park_key AS p, family, COUNT(*) AS n FROM workspace.nps_tourism.fact_reservation "
     "GROUP BY GROUPING SETS ((park_key, family), (park_key))", ("p", "family", "n")),
    ("a LATERAL VIEW over the nights of a stay",
     "SELECT night, COUNT(*) AS n FROM workspace.nps_tourism.fact_reservation "
     "LATERAL VIEW EXPLODE(SEQUENCE(1, nights)) t AS night GROUP BY night", ("night", "n")),
    ("a LATERAL subquery that counts",
     "SELECT p.park_code, x.n FROM workspace.nps_tourism.dim_park AS p, LATERAL (SELECT COUNT(*) AS n "
     "FROM workspace.nps_tourism.fact_reservation AS f WHERE f.park_key = p.park_key) AS x", ("park_code", "n")),
    ("catalog and schema in upper case",
     "SELECT COUNT(*) AS n FROM WORKSPACE.NPS_TOURISM.fact_reservation", ("n",)),
]


def structure() -> int:
    ok = True
    dashboard = db.build()
    content = db.render(dashboard)
    rel = db.OUT.relative_to(ROOT).as_posix()
    if db.OUT.exists() and db.OUT.read_bytes() == content.encode("utf-8"):
        print(f"{rel}: equal to a fresh build of its sources")
    else:
        print(f"FAIL: {rel} differs from a fresh build: run python src/dashboard_build.py")
        ok = False
    problems = db.validate(dashboard)
    for p in problems:
        print(f"FAIL: {p}")
    if not problems:
        widgets = sum(len(p["layout"]) for p in dashboard["pages"])
        print(f"validate: no problem ({len(dashboard['datasets'])} datasets, {len(dashboard['pages'])} pages, "
              f"{widgets} widgets; rules S1-S4, S6, S7, M1, F1)")
    ok &= not problems

    for d in db.DATASETS:
        found, tables = sql_problems(d.name, db.dataset_text(d), d.columns)
        for p in found:
            print(f"FAIL: {p}")
        if not found:
            print(f"{d.name}: one statement on {len(tables)} tables ({', '.join(tables)}); "
                  f"{len(d.columns)} output columns as declared; no row-level result")
        ok &= not found

    caught = total = 0
    for label, needle, make in plant_file_faults(dashboard):
        total += 1
        found = db.validate(make())
        if any(needle in p for p in found):
            caught += 1
        else:
            print(f"FAIL: planted fault not caught: {label} (problems: {found})")
    for label, rule, sql, columns in SQL_FAULTS:
        total += 1
        found, _ = sql_problems("planted", sql, columns)
        if any(p.startswith(rule) for p in found):
            caught += 1
        else:
            print(f"FAIL: planted fault not caught: {label} (problems: {found})")
    print(f"planted faults: {caught} of {total} caught")
    ok &= caught == total
    accepted = 0
    for label, sql, columns in SQL_PASSES:
        found, _ = sql_problems("accepted", sql, columns)
        if found:
            print(f"FAIL: an aggregate form is rejected: {label} (problems: {found})")
        else:
            accepted += 1
    print(f"aggregate forms accepted: {accepted} of {len(SQL_PASSES)}")
    ok &= accepted == len(SQL_PASSES)

    if not ok:
        print("FAILED: the dashboard structure has problems")
        return 1
    print("dashboard structure OK")
    return 0


# ---------------------------------------------------------------- compare

def implied_results() -> dict:
    """The CSV text of the ten results as the committed files and recorded totals imply them. hour_of_day_pt has
    no committed source beyond its park totals and busiest hour: its other hours are spread evenly here."""
    import pandas as pd
    import dashboard_results as dr

    def csv(df):
        return df.to_csv(index=False, lineterminator="\n")

    fpd = pd.read_csv(ROOT / dr.FACT_PARK_DAY, dtype=str, keep_default_na=False)
    visits = pd.read_csv(ROOT / dr.PARK_MONTH, dtype=str, keep_default_na=False)
    q = {n: pd.read_csv(ROOT / dr.QUERY_RESULTS / f"{n}.csv", dtype=str, keep_default_na=False)
         for n in ("q02_otb_lead_times", "q03_release_rush", "q07_signal_comparison")}
    out = {
        "heft": pd.DataFrame([{
            "reservations": dr.FACT_RESERVATION_ROWS, "news_matches": dr.FACT_NEWS_MATCH_ROWS,
            "gkg_files": dr.FACT_GKG_FILE_ROWS, "gkg_files_ok": dr.GKG_FILES_OK, "gkg_records": dr.GKG_RECORDS,
            "tb_downloaded": 2.89, "tb_decompressed": 9.06, "park_days": len(fpd),
            "visits": dr.column_sum(visits, "visitors")}]),
        "star_tables": pd.DataFrame([(i + 1, "monthly" if i < 6 else "detail", t, "-", n)
                                     for i, (t, n) in enumerate(dr.STAR_ROWS)], columns=db.BY_NAME["star_tables"].columns),
        "grain_ladder": pd.DataFrame([
            (1, "stays", dr.FACT_RESERVATION_ROWS, *[dr.FACT_RESERVATION_ROWS_2015_2025] * 3),
            (2, "news", dr.FACT_NEWS_MATCH_ROWS, *[dr.FACT_NEWS_MATCH_ROWS_2015_2025] * 3),
            (3, "records", dr.GKG_RECORDS, *[dr.GKG_RECORDS_2015_2025] * 3)], columns=db.BY_NAME["grain_ladder"].columns),
        "site_nights_daily": dr.fiscal_window(fpd, 2021, 2025)[list(db.BY_NAME["site_nights_daily"].columns)],
        "park_month": visits[list(db.BY_NAME["park_month"].columns)],
        "forecast_tests": dr.forecast_tests_expected(ROOT),
    }
    rows = []
    for _, r in q["q03_release_rush"].iterrows():
        total, busiest, pct = int(r["timed_camping_reservations"]), int(r["busiest_hour_pt"]), r["busiest_hour_pct"]
        top = round(total * float(pct) / 100)
        rest = [(total - top) // 23 + (1 if i < (total - top) % 23 else 0) for i in range(23)]
        counts = rest[:busiest] + [top] + rest[busiest:]
        for hour, n in enumerate(counts):
            rows.append((r["park_code"], hour, f"{hour:02d}", n, round(100 * n / total + 1e-12, 2)))
    out["hour_of_day_pt"] = pd.DataFrame(rows, columns=db.BY_NAME["hour_of_day_pt"].columns)
    texts = {name: csv(df) for name, df in out.items()}
    texts.update({name: csv(df) for name, df in q.items()})
    return {d.name: texts[d.name] for d in db.DATASETS}


def result_faults(good: dict) -> list:
    """(label, text a problem must contain, change of the CSV texts) for compare()."""
    import dashboard_results as dr

    def edit(name, fn):
        def run():
            texts = dict(good)
            df = dr.read_csv_text(texts[name])
            texts[name] = fn(df).to_csv(index=False, lineterminator="\n")
            return texts
        return run

    def cell(name, match, column, value):
        def fn(df):
            mask = (df[list(match)] == list(match.values())).all(axis=1)
            assert mask.sum() == 1, f"selftest: {match} matches {mask.sum()} rows of {name}"
            df.loc[mask, column] = value(df.loc[mask, column].iloc[0]) if callable(value) else value
            return df
        return edit(name, fn)

    def small_hour(df):
        # YOSE hour 3 down to 5 and hour 4 up by the same amount: park total and busiest hour unchanged
        i3 = df.index[(df["park_code"] == "YOSE") & (df["hour_pt"] == "3")][0]
        i4 = df.index[(df["park_code"] == "YOSE") & (df["hour_pt"] == "4")][0]
        moved = int(df.at[i3, "reservations"]) - 5
        df.at[i3, "reservations"], df.at[i4, "reservations"] = "5", str(int(df.at[i4, "reservations"]) + moved)
        return df

    return [
        ("a total one off", "heft: reservations", cell("heft", {}, "reservations", str(7_537_758))),
        ("a renamed column", "star_tables: columns", edit("star_tables", lambda df: df.rename(
            columns={"row_count": "rows"}))),
        ("a star table count off", "star_tables: row", cell("star_tables", {"table_name": "dim_date"}, "row_count",
                                                             "4749")),
        ("a grain that does not add up", "grain_ladder", cell("grain_ladder", {"sort_order": "2"},
                                                              "month_level_2015_2025", "612918")),
        ("a night on the wrong date", "site_nights_daily: row", cell(
            "site_nights_daily", {"park_code": "GRCA", "date_key": "20211001"}, "calendar_date", "2021-10-02")),
        ("a park-day missing", "site_nights_daily: 9129 rows", edit("site_nights_daily", lambda df: df.drop(
            index=5))),
        ("a visit count off", "park_month: row", cell("park_month", {"park_code": "GRCA", "month_key": "201501"},
                                                      "visitors", lambda v: str(int(v) + 1))),
        ("an hour count off", "hour_of_day_pt: GRCA sums", cell(
            "hour_of_day_pt", {"park_code": "GRCA", "hour_pt": "0"}, "reservations", lambda v: str(int(v) + 1))),
        ("a small park x hour count", "smallest park x hour count", edit("hour_of_day_pt", small_hour)),
        ("a busiest-hour share off", "busiest hour", cell("hour_of_day_pt", {"park_code": "YOSE", "hour_pt": "7"},
                                                          "pct_of_park", "36.96")),
        ("an hour label without its zero", "hour_label", cell("hour_of_day_pt", {"park_code": "ZION", "hour_pt": "7"},
                                                               "hour_label", "7")),
        ("a correlation off", "q02_otb_lead_times: row", cell(
            "q02_otb_lead_times", {"park_code": "GRCA", "days_before_day1": "0"}, "corr_vs_usual_month", "0.227")),
        ("a NULL where a value was", "q03_release_rush: row", cell("q03_release_rush", {"park_code": "YOSE"},
                                                                    "median_lead_days_other_hours", "")),
        ("a park missing", "q07_signal_comparison: 4 rows", edit("q07_signal_comparison", lambda df: df.drop(
            index=0))),
        ("a held-out MAPE off", "forecast_tests: row", cell(
            "forecast_tests", {"park_code": "ZION", "signal": "bookings"}, "mape_r", "10.13")),
        ("a park counted as lowered that was not", "res_lowered sums to 4", cell(
            "forecast_tests", {"park_code": "GRSM", "signal": "bookings"}, "res_lowered", "1")),
        ("a bar label outside the chart's order", "bar labels", cell(
            "forecast_tests", {"park_code": "YELL", "signal": "news"}, "bar_label", "YELL News")),
    ]


def run_notebook_12(texts: dict, exports: Path) -> None:
    """Runs databricks/notebooks/12_dashboard_check.py with a stand-in for spark whose dataset queries return the
    given CSV texts (integer columns as a Spark integer type, hour_label as text), writing under exports. The
    notebook's output is kept back; an AssertionError of a gate propagates."""
    import contextlib
    import io
    import os
    import types

    import pandas as pd

    spark_types = types.ModuleType("pyspark.sql.types")
    for n in ("ByteType", "ShortType", "IntegerType", "LongType", "DoubleType", "StringType"):
        setattr(spark_types, n, type(n, (), {}))
    pyspark, pyspark_sql = types.ModuleType("pyspark"), types.ModuleType("pyspark.sql")
    pyspark_sql.types, pyspark.sql = spark_types, pyspark_sql
    stand_ins = {"pyspark": pyspark, "pyspark.sql": pyspark_sql, "pyspark.sql.types": spark_types}
    by_text = {"".join(d["queryLines"]): d["name"] for d in db.build()["datasets"]}

    class Frame:
        def __init__(self, pdf):
            self.pdf = pdf
            self.schema = types.SimpleNamespace(fields=[types.SimpleNamespace(
                name=c, dataType=(spark_types.LongType() if pd.api.types.is_integer_dtype(pdf[c])
                                  else spark_types.StringType())) for c in pdf.columns])

        def toPandas(self):
            return self.pdf.copy()

    class Spark:
        def sql(self, text):
            if text.startswith(("USE ", "CREATE VOLUME ")):
                return None
            return Frame(pd.read_csv(io.StringIO(texts[by_text[text]]), dtype={"hour_label": str}))

    saved = {k: sys.modules.get(k) for k in stand_ins}
    cwd = os.getcwd()
    source = (ROOT / "databricks" / "notebooks" / "12_dashboard_check.py").read_text(encoding="utf-8")
    try:
        sys.modules.update(stand_ins)
        os.chdir(ROOT / "databricks" / "notebooks")
        with contextlib.redirect_stdout(io.StringIO()):
            exec(compile(source, "12_dashboard_check.py", "exec"),
                 {"spark": Spark(), "EXPORTS": str(exports), "__name__": "__main__"})
    finally:
        os.chdir(cwd)
        for k, module in saved.items():
            if module is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = module


def compare(results: str | None, selftest: bool) -> int:
    import dashboard_results as dr

    if selftest:
        good = implied_results()
        lines, problems = dr.compare(good)
        for p in problems:
            print(f"FAIL: implied results: {p}")
        if problems:
            return 1
        print(f"implied results pass: {len(lines)} of {len(db.DATASETS)} datasets")
        caught = 0
        faults = result_faults(good)
        for label, needle, make in faults:
            _, found = dr.compare(make())
            if any(needle in p for p in found):
                caught += 1
            else:
                print(f"FAIL: planted fault not caught: {label} (problems: {found})")
        print(f"planted faults: {caught} of {len(faults)} caught")
        if caught != len(faults):
            return 1

        # Notebook 12 on a stand-in for Spark: it must write the ten files and the zip, the zip must pass the
        # comparison, and with a planted fault it must stop before writing anything
        with tempfile.TemporaryDirectory() as tmp:
            exports = Path(tmp) / "exports"
            run_notebook_12(good, exports)
            lines, problems = dr.compare(dr.load_results(exports / "dashboard" / "dashboard.zip"))
            for p in problems:
                print(f"FAIL: notebook 12 zip: {p}")
            if problems:
                return 1
            print("notebook 12 on a stand-in for Spark: ten CSV files and dashboard.zip written; the zip passes")
            bad_exports = Path(tmp) / "bad"
            try:
                run_notebook_12(dict(good, heft=good["heft"].replace(str(dr.GKG_RECORDS), str(dr.GKG_RECORDS + 1))),
                                bad_exports)
            except AssertionError as e:
                written = sorted(p.name for p in bad_exports.rglob("*") if p.is_file())
                if written:
                    print(f"FAIL: notebook 12 wrote {written} before it stopped")
                    return 1
                print(f"notebook 12 with a planted fault stopped before writing: {str(e).splitlines()[-1]}")
            else:
                print("FAIL: notebook 12 did not stop on a planted fault")
                return 1
        print("compare selftest OK")
        return 0

    path = Path(results)
    lines, problems = dr.compare(dr.load_results(path))
    for line in lines:
        print(line)
    for p in problems:
        print(f"DIFF: {p}")
    if problems:
        print(f"RESULT: {len(problems)} difference(s) in the dataset results")
        return 1
    print(f"RESULT: the {len(db.DATASETS)} dataset results match")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Offline checks of the AI/BI dashboard")
    sub = parser.add_subparsers(dest="mode", required=True)
    sub.add_parser("structure", help="the file, validate() and the SQL rules, with planted faults")
    p = sub.add_parser("compare", help="the ten dataset results against the committed files")
    group = p.add_mutually_exclusive_group(required=True)
    group.add_argument("--results", help="folder or dashboard.zip with the CSV files of notebook 12")
    group.add_argument("--selftest", action="store_true", help="check the comparison itself")
    args = parser.parse_args()
    if args.mode == "structure":
        return structure()
    return compare(args.results, args.selftest)


if __name__ == "__main__":
    sys.exit(main())
