# Chaos E-commerce Pipeline

An end-to-end data engineering portfolio project that turns deliberately messy
e-commerce data into tested sales reports. I built the process from source-data
generation to a dashboard, including customer history, repeatable loading,
incremental transformations, daily scheduling, and email alerts.

**Current stack:** Python · Parquet · DuckDB · dbt · Apache Airflow · Docker · Streamlit

The project runs locally. It originally used Snowflake; I migrated the working
pipeline to DuckDB after the trial expired, adapting the shared dbt models and
publishing reporting files that Streamlit can read while the warehouse updates.

[Setup](local_pipeline/README.md) · [Full walkthrough](MMM.md) ·
[Detailed explanations](Explanation.md) · [Development journal](docs/journal.md)

## The problem I set out to solve

An online shop's data does not arrive perfectly organized. An order can appear
twice, arrive late, contain an invalid quantity, or disagree with its item
totals. A customer can change address, and a new field can appear in a source
file halfway through the project's history.

If those records go straight into a dashboard, revenue can be overstated and
historical sales can be assigned to the wrong region. This project demonstrates
how to retain the original data, apply explicit reporting rules, preserve
customer changes, and test the results before making them available to viewers.
All source business data is simulated.

## Architecture

![Current architecture: Airflow schedules Python generation, DuckDB loading, dbt transformations and tests, publication, and Streamlit reporting](docs/images/pipeline-architecture.png)

Airflow starts the daily job inside Docker. Python generates the files and
loads them into DuckDB; dbt captures customer history and builds the analytical
tables. After validation succeeds, the runner publishes a completed set of
Parquet reports. Streamlit reads that published version.

The architecture image reflects the current local implementation. The original
[editable architecture drawing](docs/Chaos%20E-commerce%20Pipeline%28Architecture%29.drawio)
records the earlier cloud design. The schema images below are adapted from the
editable source and star schema drawings, with selected fields for readability.

## How the data moves through the project

### 1. Generate realistic source data

The Python simulator uses Faker, pandas, and PyArrow to generate customers,
products, orders, and order items as dated Parquet files. A fixed seed and stable
identifiers make the same configuration and dates repeatable.

The simulator deliberately introduces duplicates, late-arriving orders, missing
contact details, negative quantities, incorrect order totals, and schema drift.
Daily JSON files in `data/_chaos_log/` record the injected problems so I can
compare the intended defects with the pipeline's behavior.

### 2. Load the original records into RAW

The local loader checks that all four entity files exist before changing a
batch. It replaces that date's RAW records for all four entities in one DuckDB
transaction and keeps the original record in JSON alongside event, batch,
source-file, and load-time metadata.

JSON allows an added source field to be retained without immediately changing
the RAW table. Exposing that field in a typed dbt model remains an explicit
modeling decision. Rerunning a date replaces its RAW batch rather than appending
another copy.

### 3. Clean and deduplicate in staging

The four staging models standardize names and values, cast dates and numeric
types, normalize blank strings, and keep the latest record per business key
using `ROW_NUMBER()`.

Missing values and invalid records are handled explicitly through NULL values,
flags, tests, and downstream reporting rules. They are not all silently filled
with defaults or removed from the original data.

### 4. Capture customer history

A dbt snapshot stores customer changes as Slowly Changing Dimension Type 2
(SCD2) versions. The history exposes `valid_from`, `valid_to`, and `is_current`;
each version receives its own deterministic customer key.

For example, if a customer moves from one region to another, the earlier version
remains available. An order joins to the customer version valid when the order
was placed, preserving the region associated with that historical sale.
Historical batches are replayed chronologically to capture those changes.

### 5. Enrich order items and build the star schema

Intermediate models connect order lines to their headers, products, and
historical customer versions. They calculate line measures and expose missing
matches and invalid quantities for validation and reporting.

The marts layer builds three dimensions and one central fact table. The fact's
grain is **one row per order item**, identified by `order_item_id`. It uses an
incremental `MERGE`, updating matching keys and inserting new ones. An
eight-day arrival-batch lookback, load watermarks, missing-key checks, and changed
dimension/eligibility checks allow late data and corrections to be reconsidered.

### 6. Turn validated facts into business summaries

Two summary marts provide daily revenue and revenue by historical customer
region. They are rebuilt from the current fact so late-arrival corrections flow
into the summaries after the fact updates.

Reporting includes eligible orders with valid line quantities and arithmetic.
Cancelled/returned orders and invalid lines remain visible in diagnostic counts
while contributing no reported sales. Currencies stay separate. Missing costs
remain unknown in the affected cost/margin totals instead of becoming zero.
Shipping and order-header totals are not counted again on every item.

### 7. Check the results before publication

dbt tests check uniqueness, required values, relationships, accepted values,
customer validity intervals, fact completeness, calendar integrity, and
agreement between the daily and regional summaries. Source freshness warns
after 24 hours and errors after 48 hours based on the ingestion timestamp.

The optional idempotency check compares before/after counts and fact-key
validity for a repeat run with unchanged input. Stable counts help detect
duplicates; they do not prove that every field is identical. Python tests cover
loader behavior, publication, dashboard calculations, filters, and refreshes.

### 8. Publish reports and display them in Streamlit

After the required checks pass, the runner writes immutable reporting Parquet
files into a new version folder and atomically changes a `CURRENT` pointer.
Failures before publication leave the previous successful version selected.

Streamlit reads those published files rather than opening the live DuckDB
database. The dashboard shows revenue, orders, units, average order value,
regional comparisons, cost/margin availability, quality indicators, and CSV
exports. It checks for a new publication every minute while active and can
automatically follow the latest 30 days or preserve a custom date range.

## Source data model

![Operational source model: customers have orders, orders have order items, and products appear on order items](docs/images/source-data-model.png)

| Source entity | What one record describes | How it connects |
|---|---|---|
| Customers | A customer's details at a source update | One customer can place many orders |
| Products | A product and its catalogue attributes | One product can appear on many order items |
| Orders | A purchase header, including customer and status | One order can contain many items |
| Order items | A product line with quantity, charged price, and cost | Links an order to a product |

The simulator emits daily full customer/product snapshots and batches of orders
and order items. The diagram shows logical source relationships; RAW can
contain intentional duplicates before staging deduplicates them.

[Open the original editable operational model](docs/Operational%20MODEL.drawio).

## Analytical star schema

![Star schema: dim_customer, dim_product and dim_date connect to the order-item fact, which feeds two revenue marts](docs/images/star-schema.png)

| Model | Purpose |
|---|---|
| `dim_customer` | Customer versions with surrogate keys and SCD2 validity intervals |
| `dim_product` | The latest product catalogue as a Type 1 dimension |
| `dim_date` | A generated calendar with stable date keys and calendar attributes |
| `fct_order_items` | Incrementally maintained order lines, dimension keys, measures, and quality flags |
| `mart_daily_revenue` | Revenue and diagnostic measures by order date and currency |
| `mart_daily_region_revenue` | Revenue and diagnostic measures by date, currency, historical country, and region |

Historical charged prices and costs come from the order line. Updating the
current product catalogue does not replace those historical line values.
The diagram highlights selected columns; the SQL models define the full schema.

[Open the original editable star schema](docs/Chaos_Ecommerce_Star_Schema.drawio).

## Daily orchestration and failure handling

The active Airflow DAG, `chaos_ecommerce_local`, runs at **10:20 AM Africa/Lagos**
for the preceding completed day. A December 3 scheduled run processes the
December 2 batch. One serial writer task handles generation, loading,
snapshots, builds, tests, and publication, avoiding competing DuckDB writers.

Tasks have two retries, allowing three total attempts. Catchup can schedule
missed intervals when Airflow returns. Configured email callbacks attempt a
success notification or a final-failure alert through Brevo SMTP. Airflow logs
contain the detailed run and dbt progress.

The computer and Docker must be running for local execution. The preserved
Snowflake Cosmos DAG is separate and paused; the active local path runs dbt
sequentially rather than creating one Airflow task per model.

## Tools and responsibilities

| Tool | What I used it for |
|---|---|
| Python and Faker | Repeatable source generation, deliberate defects, loading, and pipeline control |
| pandas, PyArrow, and Parquet | Data preparation, daily file storage, and reporting exports |
| DuckDB | Local RAW storage and analytical SQL execution |
| dbt and dbt-duckdb | Staging, snapshots, joins, dimensions, incremental facts, summaries, and data tests |
| Airflow and Docker Compose | Scheduling, retries, task logs, and a consistent execution environment |
| PostgreSQL, Redis, and Celery | Airflow metadata storage, task queuing, and worker execution |
| Streamlit and Altair | Interactive reporting, charts, filters, and downloads |
| Brevo SMTP | Email notifications |
| pytest | Automated Python and dashboard checks |
| Git and GitHub | Version control and source/documentation sharing |

## What this project demonstrates

- Preserving original records while cleaning and deduplicating downstream.
- Retaining schema additions in RAW without silently changing typed models.
- Capturing customer changes and using the correct historical version in facts.
- Handling repeated loads, late arrivals, corrections, and incremental updates.
- Making reporting rules and incomplete data visible to dashboard users.
- Testing data before publishing a consistent reporting version.
- Automating execution with retries, logs, and email notifications.
- Adapting an existing warehouse implementation from Snowflake to DuckDB.

The implementation includes 14 dbt models, including two ephemeral models,
plus the customer snapshot. Product ranking is possible from the fact and product
dimension, but a dedicated product-performance mart and dashboard page have
not been added.

## Run it and explore further

Start with the [DuckDB setup and operating guide](local_pipeline/README.md) for
environment installation, initial historical loading, daily runs, and Docker
commands. The dashboard runs at `http://localhost:8501`; Airflow is separate at
`http://localhost:8080`. These are local services, not public hosted demos.

| Guide | What it contains |
|---|---|
| [SETUP.md](SETUP.md) | The previous README, including cloning and original Snowflake setup instructions |
| [Local pipeline guide](local_pipeline/README.md) | Current DuckDB configuration, chronological bootstrap, daily execution, and writer precautions |
| [Dashboard guide](dashboard/README.md) | Streamlit startup, metrics, filters, refresh behavior, and tests |
| [MMM.md](MMM.md) | The complete current journey in everyday language with technical explanations |
| [Explanation.md](Explanation.md) | Detailed layer/checklist explanations and the original project history |
| [Development journal](docs/journal.md) | Implementation decisions, recorded checks, and fixes |

Source files live in `simulator/`, `local_pipeline/`, `dbt_project/`,
`airflow/`, and `dashboard/`. The original Snowflake loader remains in
`ingestion/`. Generated business data, local databases, reports, logs, virtual
environments, and real credentials are excluded from Git; a fresh clone must
recreate its environment and generate/load data before the dashboard can report.
