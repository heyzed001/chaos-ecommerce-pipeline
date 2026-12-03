# Streamlit sales dashboard

Local, read-only reporting from published DuckDB reports or the existing Snowflake marts. It runs separately
from Airflow and does not generate data, load batches, run dbt, or change tables.

## Start it

From the repository root, in the Python environment used for this project:

```powershell
python -m pip install -r dashboard/requirements.txt
python -m streamlit run dashboard/app.py --server.address 127.0.0.1 --server.port 8501 --server.headless true --browser.gatherUsageStats false
```

Open **http://localhost:8501**. Keep the terminal running; Ctrl+C stops the app.
This is separate from Airflow's dashboard on port 8080. Docker is not needed to
serve this local app. With `DASHBOARD_BACKEND=duckdb` in root `.env`, complete
the local pipeline first to publish reports. With the Snowflake backend,
Snowflake must be reachable and its reporting tables built.

The original local environment on this machine is in `.gitignore/.venv`. If it
is not activated, use its Python explicitly:

```powershell
& '.\.gitignore\.venv\Scripts\python.exe' -m streamlit run dashboard/app.py --server.address 127.0.0.1 --server.port 8501 --server.headless true --browser.gatherUsageStats false
```

A fresh clone should create a normal `.venv` as described in the root README.
Dashboard requirements are separate so Airflow images do not install UI packages.

## Credentials and permissions

The app reuses `ingestion.connection.load_settings`: real environment variables
take priority, followed by root `.env`. The old `.gitignore/.env` is a fallback
only if root `.env` is absent. No passwords are displayed or stored in source.
Password and existing key-pair settings are supported. Do not add credentials
to the dashboard files or paste them into a browser form.

The existing `SNOWFLAKE_DATABASE` is used. Optional `SNOWFLAKE_MARTS_SCHEMA`
defaults to `MARTS`; names must be plain SQL identifiers. Restart the app after
changing credentials or account settings because dotenv/process values persist.

The role needs warehouse/database/schema USAGE and SELECT on:

- `MARTS.MART_DAILY_REVENUE`
- `MARTS.MART_DAILY_REGION_REVENUE`
- `MARTS.FCT_ORDER_ITEMS`

You can use a role with only those reporting permissions for the app. The
current local configuration reuses your existing pipeline role; this does not
create a separate read-only role automatically. The application code executes
SELECT statements only, with bound filter values and validated identifiers.
Queries have timeouts and a `chaos_ecommerce_dashboard` query tag.

The launch command binds to this computer only. External deployment,
authentication, and Streamlit-in-Snowflake hosting are not configured here.

## What it shows

- Single-currency KPIs: eligible net line revenue, eligible orders, units and AOV.
- Revenue and order trends by **order date**, not ingestion date.
- Cost/margin totals that stay unavailable if any included group lacks costs.
- Regional revenue based on the customer version valid at order time; unknown
  geography is retained. Country filters affect the Regions tab only.
- Overlapping diagnostic counts for excluded statuses, invalid lines, missing
  history and incomplete costs. These indicators must not be summed together.
- Latest batch/source-load information represented in the fact. This is not
  a guaranteed timestamp for the last successful summary-mart build.
- Daily and regional CSV downloads for the chosen filters.

Average order value is derived from the daily mart's revenue / order count.
Currencies are never combined. The dashboard does not repeat revenue rules by
recalculating raw fact revenue: it uses the two dbt summary marts. It does not
claim missing dates are zero sales. No product-ranking mart is added here.

## Refresh and checks

**Auto-sync published reports** checks the local published-version pointer
every minute while the page is active. A new version triggers a full page
rerun and fresh reads from that publication. It does not open the live DuckDB
database, so the dashboard can stay open during pipeline writes. Only a
successful local pipeline run publishes a new version.

**Follow latest 30 days** is enabled by default. Its date range advances when
the latest available order date changes. Turn it off to choose a custom range;
custom selections are retained when new reports arrive. The daily pipeline
processes the previous day's batch, so December 3's scheduled run normally
publishes data through December 2.

Reads are cached for five minutes. Local cache keys include the publication
version; Snowflake keys include account/user/role/warehouse/database/schema.
Cache expiry alone does not rerun an idle page. **Refresh data** clears the
reporting caches and reads the current reports immediately. Automatic version
checks apply to the local DuckDB backend; use Refresh data for Snowflake, where
a read may resume the configured warehouse and consume compute.

The local app is designed for one configured account/role. It is not a
multi-tenant application with separate viewer identities. Connection errors
show only their type/code, not raw credential-bearing exception text.

Read-only connection smoke check:

```powershell
python -m dashboard.check_connection
```

Offline aggregation, query and UI tests (network calls mocked):

```powershell
python -m pytest dashboard/tests -q
```

If a mart is missing or empty, finish the pipeline rather than generating sample
sales in the UI. An error can also mean expired credentials, missing SELECT/
USAGE grants, an unavailable warehouse, or a network problem.
