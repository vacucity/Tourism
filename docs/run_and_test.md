# How to run and test

The commands that run the pipeline, the local test runs and CI. The short version is under
[Deployment](../README.md#deployment) in the README.

## How to run

Python 3.12 with [uv](https://docs.astral.sh/uv/). From the repository root:

```
uv sync
```

Small feeds (each writes a new `pull_date=` folder):

```
uv run python src/ingest/nps_visitation.py
uv run python src/ingest/noaa_weather.py
uv run python src/ingest/federal_holidays.py
uv run python src/ingest/google_trends.py
```

GDELT scan, export and precision sample (see `docs/gdelt_scan.md` for the shard dates):

```
uv run python src/ingest/gdelt_gkg.py scan --start 2015-02-18 --end 2026-11-08 --workers 6
uv run python src/ingest/gdelt_gkg.py status
uv run python src/ingest/gdelt_gkg.py export --start 2017-03-01 --end 2019-06-30 --shard s2
uv run python src/ingest/gdelt_gkg.py sample --n 100
```

Shard s1 (2015-02-18 to 2017-02-28) needs `--allow-incomplete` on `export`, because one file fails its MD5 check.

Reservations. The loader and the extract read `MYSQL_URL` from a local `.env` file, which is not committed. The
loader writes to the database named there; the extract reads the database given by `--database`:

```
uv run python src/ingest/ridb_download.py --fiscal-years 2015 2016 2017 2018 2019 2020 2021 2022 2023 2024 2025
uv run python src/load_mysql.py --fiscal-years 2015 2016 2017 2018 2019 2020 2021 2022 2023 2024 2025
mysql -u <user> -p <database> --table < mysql/02_checks.sql
uv run python src/extract_reservations.py --database <database>
```

Databricks, as one job (after the private pull has been uploaded once, step 3 of the next list):
1. In the Git folder, click the branch name and then **Pull**.
2. Open `databricks.yml`, click the **Deployments** icon, choose the target `dev` and click **Deploy**; read the
   validation dialog, then click **Deploy** in the confirmation. The job then appears under **Bundle resources**.
   If the dialog rejects the `engine` key, delete that line of `databricks.yml` and deploy again.
3. Start a run with the play icon next to `nps_tourism_pipeline` under **Bundle resources**, or in **Jobs &
   Pipelines** with **Run now**. The run page shows the graph and each task's output.
4. When the run has finished, and before any Pull, open `databricks/jobs/job_run_report` and click **Run all**.
   Download the two files it writes from **Catalog > workspace > nps_tourism > Volumes > exports > job_runs**
   (the kebab menu of each file, **Download file**) to `docs/job_runs/`.
5. If a task failed for a reason other than its data (a platform error, the daily quota), **Repair run** on the run
   page reruns it and the tasks after it.

Without the workspace deploy, the Databricks CLI deploys the same files from PowerShell. A CLI deploy uploads a
copy of the working tree, and the job runs that copy, so deploy from a clean checkout of a pushed commit. The run
report records the commit of the Git folder, which is then not necessarily the copy that ran:

```
winget install Databricks.DatabricksCLI
databricks auth login --host <workspace URL> --profile DEFAULT
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run -t dev nps_tourism_pipeline
```

To see a gate stop the job, upload any small file, such as `fault_test.txt`, into
`landing/ridb_reservations/` of the landing Volume and run the job: the pre-flight of 05 allows only `pull_date=`
folders there. Then delete the file and click **Repair run**.

Databricks, notebook by notebook:
1. Create a Git folder from this repository.
2. Run `00_setup`, `01_bronze`, `02_silver`, `03_gold` and `04_export_gold` in order, each with Run all.
3. For the reservation tables, upload a `pull_date=` folder from `data/work/landing/ridb_reservations/` to
   `/Volumes/workspace/nps_tourism/landing/ridb_reservations/`. Then run `05_reservations` and `06_forecast_test`.
4. Run `07_gdelt_news` for the GDELT tables. `08_news_test` runs once, as `docs/week8/news_test_spec.md` sets; it
   ran on 2026-11-28.
5. Run `09_star_schema` with Run all, after `03_gold`, `05_reservations` and `07_gdelt_news`.
6. Run `10_detail_star` with Run all, after `09_star_schema`. Rerun it after every rerun of 09: 09 drops the foreign
   keys of 10 that reference `dim_park`. Download `fact_park_day.csv` from the `exports` Volume and compare it with
   the recomputation (the last cell of 10 gives the command, `tests/check_detail_star.py compare-export`).
7. Run `11_queries` with Run all, after `10_detail_star`. Download `queries.zip` from
   `exports/queries/` in the Volume and compare it with the recomputation (the last cell of 11 gives the
   command, `tests/check_queries.py compare`).
8. Run `12_dashboard_check` with Run all, after `11_queries`. Download `dashboard.zip` from `exports/dashboard/` in
   the Volume and compare it with the committed files (`tests/check_dashboard.py compare --results <zip>`). Then
   import `databricks/dashboard/nps_tourism.lvdash.json` on the Dashboards page (Import dashboard from file) and
   choose a SQL warehouse.

`09_star_schema` also runs on local PySpark, with every table as a temporary view and the Unity Catalog statements
skipped. It needs Java 17 or 21 (`JAVA_HOME`) and runs from the repository root. `gold_park_month` must be a CSV
with all 24 columns, such as the `gold_park_month.csv` that `04_export_gold` writes:

```
uv run --no-project --python 3.12 --with pyspark==4.3.0 --with pandas==2.2.3 --with numpy==2.1.3 python -I tests/run_notebook_local.py --notebook databricks/notebooks/09_star_schema.py --all-columns --table gold_park_month=<folder>/gold_park_month.csv --table gold_park_month_reservations=docs/week8/a2_inputs/gold_park_month_reservations.csv --table gold_month_gkg=docs/week8/news_inputs/gold_month_gkg.csv --table gold_park_month_news=docs/week8/news_inputs/gold_park_month_news.csv --out <scratch folder>
```

`10_detail_star` reads the private reservation pull, so it is tested locally in two steps, from the repository root,
before it runs on Databricks. `tests/check_detail_star.py expect` needs no Spark: it recomputes every expected number
of 10 at full scale from `data/work/landing/ridb_reservations/` and `data/landing`, and compares the roll-ups with the
committed exports; its last line must be `RESULT: every roll-up equals the committed exports`. `sample` writes a
consistent sample as CSV stand-ins, and the local run executes 09 then 10 on it in one Spark session. The sample and
Spark's scratch files hold reservation rows, so both scripts refuse a folder outside the git-ignored `data/work/`;
delete `<run>/spark_tmp` after the run:

```
uv run --no-project --python 3.12 --with duckdb==2.0.0 --with pandas==2.2.3 --with numpy==2.1.3 python -I tests/check_detail_star.py expect
uv run --no-project --python 3.12 --with duckdb==2.0.0 --with pandas==2.2.3 --with numpy==2.1.3 python -I tests/check_detail_star.py sample --out-dir data/work/detail_local/sample
uv run --no-project --python 3.12 --with pyspark==4.3.0 --with pandas==2.2.3 --with numpy==2.1.3 python -I tests/run_notebook_local.py --notebook databricks/notebooks/09_star_schema.py --notebook databricks/notebooks/10_detail_star.py --all-columns --table silver_reservations=data/work/detail_local/sample/silver_reservations.csv --table silver_gdelt_matches=data/work/detail_local/sample/silver_gdelt_matches.csv --table silver_gdelt_files=data/work/detail_local/sample/silver_gdelt_files.csv --table silver_holidays=data/work/detail_local/sample/silver_holidays.csv --table gold_park_month=data/work/detail_local/sample/gold_park_month.csv --table gold_park_month_reservations=data/work/detail_local/sample/gold_park_month_reservations.csv --table gold_month_gkg=data/work/detail_local/sample/gold_month_gkg.csv --table gold_park_month_news=data/work/detail_local/sample/gold_park_month_news.csv --out data/work/detail_local/<run>
uv run --no-project --python 3.12 --with duckdb==2.0.0 --with pandas==2.2.3 --with numpy==2.1.3 python -I tests/check_detail_star.py compare-export --export data/work/detail_local/<run>/exports/fact_park_day.csv --sample-dir data/work/detail_local/sample
```

After 10 has run on Databricks, `compare-export --export <folder>/fact_park_day.csv`, without `--sample-dir`,
compares the downloaded file with the recomputation at full scale.

`11_queries` is tested the same way. `tests/check_queries.py expect` recomputes the eight query results at full
scale without Spark and writes them to `data/work/query_local/expect/`. On local PySpark, `11_queries` runs as a
third notebook after 09 and 10 on the same sample; `tests/run_notebook_local.py` turns the full table names
`workspace.nps_tourism.<table>` of the query files into the temporary views. Then `compare --sample-dir`
checks the exported results against a recomputation from the sample (delete `<run>/spark_tmp` after the run):

```
uv run --no-project --python 3.12 --with duckdb==2.0.0 --with pandas==2.2.3 --with numpy==2.1.3 python -I tests/check_queries.py expect
uv run --no-project --python 3.12 --with pyspark==4.3.0 --with pandas==2.2.3 --with numpy==2.1.3 python -I tests/run_notebook_local.py --notebook databricks/notebooks/09_star_schema.py --notebook databricks/notebooks/10_detail_star.py --notebook databricks/notebooks/11_queries.py --all-columns --table silver_reservations=data/work/detail_local/sample/silver_reservations.csv --table silver_gdelt_matches=data/work/detail_local/sample/silver_gdelt_matches.csv --table silver_gdelt_files=data/work/detail_local/sample/silver_gdelt_files.csv --table silver_holidays=data/work/detail_local/sample/silver_holidays.csv --table gold_park_month=data/work/detail_local/sample/gold_park_month.csv --table gold_park_month_reservations=data/work/detail_local/sample/gold_park_month_reservations.csv --table gold_month_gkg=data/work/detail_local/sample/gold_month_gkg.csv --table gold_park_month_news=data/work/detail_local/sample/gold_park_month_news.csv --out data/work/query_local/<run>
uv run --no-project --python 3.12 --with duckdb==2.0.0 --with pandas==2.2.3 --with numpy==2.1.3 python -I tests/check_queries.py compare --results data/work/query_local/<run>/exports/queries --sample-dir data/work/detail_local/sample
```

On 2026-12-02 the run passed with one scratch step added between 10 and 11 (see [Queries](pipeline.md#queries)); the
command above, without that step, has not completed a run.

After 11 has run on Databricks, `compare --results <folder>/queries.zip`, without `--sample-dir`, compares the
downloaded results with the recomputation at full scale.

The first three notebooks of the Job run on local PySpark on `data/landing`, with the gates of 02 and 03 (Java 17
or 21). The Job files and the run report are checked without Spark:

```
uv run --no-project --python 3.12 --with pyspark==4.3.0 --with pandas==2.2.3 --with numpy==2.1.3 python -I tests/run_notebook_local.py --notebook databricks/notebooks/01_bronze.py --notebook databricks/notebooks/02_silver.sql --notebook databricks/notebooks/03_gold.sql --out <scratch folder>
uv run --no-project --python 3.12 --with pyyaml==6.0.2 python -I tests/check_job_yaml.py
uv run --no-project --python 3.12 --with pandas==2.2.3 --with databricks-sdk==0.67.0 python -I tests/check_job_report.py
```

Snowflake (history: the trial expired; the steps are kept for reference):
1. Run `snowflake/01_setup.sql` in a Snowsight worksheet.
2. Upload `gold_park_month.csv` from the Databricks `exports` Volume to `NPS_TOURISM.STAGING.NPS_STAGE`.
3. Run `02_load_star.sql`, then `03_checks.sql`, one statement at a time.
4. Upload `docs/week8/a2_inputs/gold_park_month_reservations.csv` to the same stage, then run
   `04_load_reservations.sql` and `05_checks_reservations.sql`, one statement at a time.
5. Upload `docs/week8/news_inputs/gold_month_gkg.csv` and `docs/week8/news_inputs/gold_park_month_news.csv` to the
   same stage, then run `06_load_news.sql` and `07_checks_news.sql`, one statement at a time. 06 needs the
   dimensions loaded by `02_load_star.sql`. This step was never run in Snowflake.

The A2 part 2 test can be rerun without the private data, from the committed aggregates:

```
uv run python src/a2_forecast.py --park-month docs/week8/a2_inputs/a2_inputs_park_month.csv --camping-facility-month docs/week8/a2_inputs/gold_facility_month_camping.csv --out <folder>
uv run python tests/check_a2_rerun.py --summary <folder>/a2_forecast_summary.csv --monthly <folder>/a2_forecast_monthly.csv
```

`tests/check_a2_rerun.py` compares the two written files with the committed outputs of 06 and states the verdict.

The demo page, `docs/index.html`, is written from the committed dataset CSV files of the dashboard, the Job's run
report in `docs/job_runs/`, the README (the facts and numbers its captions and pipeline diagram rely on) and
`src/dashboard_build.py` (the answer sentence and notes), so rebuild it after any of them changes:

```
uv run --no-project --python 3.12 python -I src/demo_build.py
uv run --no-project --python 3.12 python -I src/demo_build.py --check
```

GitHub Pages serves it from the `docs` folder of `main` (Settings > Pages > Deploy from a branch), at
https://vacucity.github.io/Tourism/.

## CI

`.github/workflows/ci.yml` runs on GitHub Actions on every push and pull request to `main`. It uses only committed
files: no secrets, no private data, and no network beyond installing Python, Java and packages. Four jobs run on
`ubuntu-latest`:
- `offline-checks`, Python 3.12 with `uv.lock` (`uv sync --locked`):
  - compiles every `.py` file in `src`, `tests` and `databricks`;
  - runs the `src/gdelt_url_rule.py` self-tests and `src/gdelt_sample.py check` (never `draw`, `score` or
    `check-labels`);
  - reruns the A2 part 2 test from `docs/week8/a2_inputs/` and compares it with the committed outputs, with
    `tests/check_a2_rerun.py`;
  - checks the Job definition with `tests/check_job_yaml.py`, and runs the job run report on a stand-in Jobs API
    with `tests/check_job_report.py`, once with `databricks-sdk` 0.67.0 and once with 0.122.0;
  - checks the dashboard: `src/dashboard_build.py --check`, `tests/check_dashboard.py structure` and
    `tests/check_dashboard.py compare --selftest`;
  - checks, with `src/demo_build.py --check`, that `docs/index.html` is what `src/demo_build.py` writes and that
    `docs/.nojekyll` exists;
  - checks the MCP server: `uv lock --script src/mcp_server.py --check` (its lock file is current), then
    `tests/check_mcp.py`, a real MCP client session with the server as a local process.
- `mcp-docker`: builds the `Dockerfile` (the MCP server, its pinned packages and the CSV files it loads) and runs
  `tests/check_mcp.py --docker-image` on the server in the container.
- `notebooks-01-03-local`, Java 21 with PySpark 4.3.0: runs `01_bronze`, `02_silver` and `03_gold` on local Spark,
  on `data/landing`, with `tests/run_notebook_local.py`. A gate of 02 or 03 that fails stops the run and fails the
  job.
- `notebook-07-local`, Java 21 with PySpark 4.3.0: runs `07_gdelt_news` on local Spark with
  `tests/run_notebook_local.py`, then checks its two exports with `tests/check_gdelt_gold.py`.

CI compiles `10_detail_star.py`, `11_queries.py`, `tests/check_detail_star.py` and `tests/check_queries.py` but
runs none of them: they need the private reservation pull.

To see the results, open the repository on GitHub and click the **Actions** tab, then the **CI** workflow. Each run
lists the four jobs, with the log of every step. A pull request shows the same jobs under its checks.

