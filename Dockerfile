# The MCP server of src/mcp_server.py in a container: read-only SQL over the committed CSV files.
#   Build:  docker build -t nps-tourism-mcp .
#   Check:  docker run --rm nps-tourism-mcp --check
#   Serve:  docker run -i --rm nps-tourism-mcp        (stdio; -i keeps stdin open for the MCP client)
# .dockerignore sends only the files copied below: .env, data/ and the git history never reach the image.
FROM python:3.12-slim

# uv, the version that wrote src/mcp_server.py.lock
RUN pip install --no-cache-dir uv==0.12.5

WORKDIR /app
COPY src/mcp_server.py src/mcp_server.py.lock src/
COPY src/ingest/parks.py src/ingest/

# The script's pinned dependencies, with their hashes, from its lock file
RUN uv export --script src/mcp_server.py --format requirements.txt --no-header --output-file /tmp/requirements.txt \
    && uv pip install --system --no-cache --require-hashes -r /tmp/requirements.txt \
    && rm /tmp/requirements.txt

# The 19 aggregate CSV files the server loads (TABLES in src/mcp_server.py)
COPY docs/star_runs/fact_park_day.csv docs/star_runs/
COPY docs/star_runs/dashboard/park_month.csv docs/star_runs/dashboard/hour_of_day_pt.csv \
     docs/star_runs/dashboard/forecast_tests.csv docs/star_runs/dashboard/star_tables.csv docs/star_runs/dashboard/
COPY docs/star_runs/queries/*.csv docs/star_runs/queries/
COPY docs/week8/a2_inputs/gold_park_month_reservations.csv docs/week8/a2_inputs/gold_facility_month_camping.csv \
     docs/week8/a2_inputs/a2_forecast_monthly.csv docs/week8/a2_inputs/
COPY docs/week8/news_inputs/gold_park_month_news.csv docs/week8/news_inputs/gold_month_gkg.csv \
     docs/week8/news_inputs/news_forecast_monthly.csv docs/week8/news_inputs/

# Load every table once while building, then run as an unprivileged user
RUN python src/mcp_server.py --check
USER nobody
ENTRYPOINT ["python", "src/mcp_server.py"]
