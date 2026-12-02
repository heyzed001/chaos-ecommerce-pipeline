# Free local warehouse

DuckDB is the database at `local_warehouse/ecommerce.duckdb`. There are no
Snowflake credentials or cloud billing requirements for this execution path.
The existing Snowflake implementation remains available through its original
profile and paused `chaos_ecommerce_daily` DAG.

## Setup and rebuild

Use Python 3.12 and install `local_pipeline/requirements.txt` in `.venv-duckdb`.
Root `.env` contains `DUCKDB_PATH=local_warehouse/ecommerce.duckdb` and
`DASHBOARD_BACKEND=duckdb`. Existing Snowflake settings may remain in the file
but are not used by the local runner.

From the repository root:

```powershell
.\.venv-duckdb\Scripts\python.exe -m local_pipeline.run --bootstrap
```

This loads existing complete local Parquet batches in date order, snapshots
customers chronologically, builds all 14 models, runs the selected source/model
tests and separate snapshot tests, then publishes reports. No snapshot table is
reset. `pipeline.completed_snapshots` tracks completed daily snapshot inputs so
a failed bootstrap can resume. Model/test failures stop publication. Missing
entity files stop the batch before any replacement; all four RAW replacements
share a transaction. JSON preserves added fields. Metadata and stable event IDs
are retained. Incremental facts use the adapter's MERGE on order_item_id.

Daily manual load and idempotency check of the latest completed date:

```powershell
.\.venv-duckdb\Scripts\python.exe -m local_pipeline.run --date 2026-12-01
.\.venv-duckdb\Scripts\python.exe -m local_pipeline.run --date 2026-12-01 --check-idempotency
```

Use your actual latest date. Do not replay older source versions into newer
customer history. A count check requires previously built tables and unchanged
input; it detects changed counts and invalid fact keys, not all changed values.
Run only one warehouse writer. Stop/wait for Airflow before manual writes.

## Dashboard

The dashboard's DuckDB backend reads immutable Parquet reports published after
all tests pass, rather than opening the live DuckDB database. This avoids reader
locks during warehouse writes. Complete versions are under
`local_warehouse/reports/<version>/`; an atomically replaced CURRENT pointer
selects the latest completed version. Failed runs leave the last successful
dashboard reports available. The sidebar's cache/refresh controls still apply.
The database, reports, temporary logs and Python environment are ignored by Git.

The existing Streamlit environment can continue to serve the app; it needs
pandas/pyarrow, not DuckDB, to read published reports. Snowflake dashboard mode
can be selected explicitly with `DASHBOARD_BACKEND=snowflake` and a server restart.

## Docker Airflow

Build the existing base image first on a clean machine, then the local extension:

```powershell
docker compose -f airflow/docker-compose.yaml --env-file airflow/.env build
docker compose -f airflow/docker-compose.yaml -f airflow/docker-compose.override.yaml --env-file airflow/.env build
docker compose -f airflow/docker-compose.yaml -f airflow/docker-compose.override.yaml --env-file airflow/.env up -d --no-build
```

From airflow/, ordinary docker compose commands automatically load the local override.
From the repository root with explicit -f flags, use BOTH files for local starts/builds. The local override mounts
the loader/profile and local warehouse directory, and sets the Linux database
path. Database formats are shared; native Windows and Linux must use the same
DuckDB version (pinned to 2.0.1). Do not write simultaneously from the host and
container. Do not remove the PostgreSQL volume or discard Airflow history.

`chaos_ecommerce_local` runs at 10:20 Africa/Lagos for the preceding completed
day, starting with the December 2 batch due on December 3. It generates the
day's files, runs the local runner, tests and report publication sequentially.
One active run/task avoids DuckDB multi-process write conflicts. Email callbacks
are retained. A manual run can specify `batch_date` and `check_idempotency`.

The local DAG uses a single writer task rather than Cosmos's parallel per-model
operators. dbt model/test progress appears in its log. The existing Snowflake
Cosmos DAG remains separate and paused; do not enable both daily generators for
the same inputs. Both files remain importable for review.

## SQL portability

Shared models use adapter-aware JSON extraction, date/timestamp conversion,
calendar generation, and customer timestamp formatting. DECIMAL casts work in
both databases. Source catalog references follow the DuckDB target locally;
the Snowflake database environment reference remains on the Snowflake target.
Keys are stable within an engine, but customer hash formatting and timestamp
precision differ between engines: rebuild dependent local facts from local
dimensions instead of mixing Snowflake dimension keys into local facts.

## Tests

```powershell
.\.venv-duckdb\Scripts\python.exe -m pytest local_pipeline/test_local.py -q
```

The full runner executes live DuckDB/dbt checks. Existing Snowflake SQL fixture
tests still use an explicit Snowflake adapter shim; passing those does not mean
an expired cloud account has been reactivated.

If packages.yml changes, run dbt deps explicitly before the next local build. Installed dbt_utils is reused for normal offline runs.
