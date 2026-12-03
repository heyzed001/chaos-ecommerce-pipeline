# The Whole Journey of the E-commerce Pipeline

This guide explains the project simply, then connects each step to its technical implementation.

**Current setup:** Python, Parquet, DuckDB, dbt, Docker-based Airflow, and Streamlit.

**We still use dbt. Snowflake was replaced by DuckDB for local execution.** The original Snowflake implementation and its Cosmos DAG are preserved, but that DAG is paused.

## The project in everyday language

Imagine a pretend online shop with an automatic bookkeeper.

The shop produces messy receipts. Your pipeline stores the original receipts, organizes them, remembers customer changes, checks calculations, and displays the results.

```text
Create shop data
      ↓
Save daily files
      ↓
Load them into DuckDB
      ↓
Remember customer changes
      ↓
Clean and connect the records
      ↓
Build sales tables
      ↓
Check the results
      ↓
Publish reporting files
      ↓
Display them in Streamlit
```

Airflow controls when the work happens. Docker provides the environment in which Airflow runs.

## 1. The simulator creates the pretend shop

**Simply:** Someone writes fake receipts so you can practise bookkeeping.

The simulator creates four datasets:

| Dataset | Simple meaning |
|---|---|
| Customers | Who buys things |
| Products | What the shop sells |
| Orders | The overall purchase |
| Order items | Each product inside that purchase |

One order containing three different products normally has three order-item records.

**Technically:** The Python code in `simulator/` generates these datasets using a fixed seed and stable identifiers. With the same code, dates, and configuration, it produces the same logical records again.

It deliberately creates problems such as duplicate orders, late arrivals, missing contacts, negative quantities, incorrect header totals, and optional extra fields.

That is why the project is called Chaos E-commerce: it practises handling imperfect data.

## 2. The simulator saves daily files

**Simply:** Each day's paperwork goes into labelled folders.

```text
data/customers/2026-12-01.parquet
data/products/2026-12-01.parquet
data/orders/2026-12-01.parquet
data/order_items/2026-12-01.parquet
```

**Technically:** pandas organizes the records, and PyArrow helps write Parquet files. Parquet is a compact file format that carries type information.

The simulator also writes a daily chaos log:

```text
data/_chaos_log/2026-12-01.json
```

This records the defects injected into that batch. It does not tell you whether Airflow or dbt completed successfully; those have separate logs.

## 3. The loader puts the files into DuckDB

**Simply:** The bookkeeper brings the original receipts into the filing cabinet.

The local filing cabinet is:

```text
local_warehouse/ecommerce.duckdb
```

**Technically:** `local_pipeline/run.py` reads the Parquet files and loads four tables into the `RAW` schema.

| Field | Meaning |
|---|---|
| `_record` | The complete source record, stored as JSON |
| `_event_id` | Identifier for that emitted event |
| `_batch_date` | Which delivery the record belongs to |
| `_source_file` | Which file supplied it |
| `_loaded_at` | When the local pipeline loaded it |

RAW keeps the original evidence, including mistakes and repeated business records.

### Loading the same date again

The local loader starts a transaction, deletes that date's existing rows, inserts the replacement records, and commits all four entity replacements together. If replacement fails, it rolls back that transaction.

It replaces that batch, not the entire history.

## 4. The snapshot remembers customer changes

**Simply:** When a customer moves house, you keep the old address in the history book.

Suppose Tola lived in Lagos when an order was placed, then later moved to Ibadan. The old order should remain a Lagos sale.

**Technically:** The dbt snapshot `snap_customers` implements Slowly Changing Dimension Type 2, or SCD Type 2.

An illustrative history looks like this:

| Customer | Region | Valid from | Valid until | Current? |
|---|---|---|---|---|
| Tola | Lagos | November 1 | December 1 | No |
| Tola | Ibadan | December 1 | Open | Yes |

A changed source `updated_at` can create a new version. Reloading an unchanged version should not create another version merely because its load time changed.

For the initial rebuild, the pipeline replayed customer batches oldest to newest. A checkpoint table records completed snapshot dates so an interrupted rebuild can resume.

## 5. Staging makes the records consistent

**Simply:** Someone rewrites the messy paperwork into a standard format.

**Technically:** The four staging models are:

```text
stg_customers
stg_products
stg_orders
stg_order_items
```

They extract fields from RAW JSON, convert types, trim spaces, normalize selected text, turn appropriate blanks into NULL, and select one preferred record per business key. Useful load metadata remains available.

Repeated copies of the same `order_item_id` become one selected staging record.

Staging does not silently turn a negative quantity into a positive one. Problems remain visible for later rules and checks.

These models are mainly views: saved queries over the underlying data.

## 6. Intermediate models connect the information

**Simply:** Match each receipt line to its order, product, and customer.

**Technically:** `int_order_items_enriched` joins staging records with customer history.

An order item gains its order date/status, customer, product descriptions, historically valid customer version, calculated amounts, and quality flags.

The historical customer join asks whether the order happened during that version's validity period. It does not simply pick today's address.

Left joins keep unmatched items visible rather than silently dropping them. Tests check whether joins multiply or lose records unexpectedly.

## 7. Dimensions describe the sale

**Simply:** Dimensions are reference books beside the sales ledger.

| Dimension | What it describes |
|---|---|
| `dim_date` | Calendar dates, months, years, and weekdays |
| `dim_product` | Latest product descriptions |
| `dim_customer` | Captured customer versions |

**Technically:** Dimensions provide stable keys for joining descriptive information to sales.

The product dimension keeps the latest catalogue state. The customer dimension keeps historical versions. The generated calendar exists independently of whether sales occurred on every date.

Historical prices and costs come from order lines; current catalogue prices do not replace them.

## 8. The fact table becomes the detailed sales ledger

**Simply:** This is the organized list of items purchased.

**Technically:** `fct_order_items` stores one row per order item. It includes dimension keys, quantities, prices, historical line costs, discounts, totals, and quality flags.

It is incremental and uses MERGE:

```text
Item key already exists → update its row
Item key is new         → insert its row
```

This helps prevent repeated deliveries from creating extra sales.

The model reprocesses an eight-day arrival window and includes other tracked changes, such as unseen items, source corrections, changed dimension keys, and changed revenue eligibility. An old order date does not automatically exclude a newly arriving record.

Source deletions are not automatically propagated by this incremental model. Some changes require an intentional fact full refresh.

## 9. Reporting rules decide what counts as sales

**Simply:** Not every receipt should contribute to the management report.

For example:

```text
2 items × NGN 5,000 = NGN 10,000
Discount           = NGN 1,000
Net line revenue   = NGN 9,000
```

A separate shipping charge is not included in this project's line-revenue measure.

**Technically:** The shared ephemeral model `revenue_line_items` applies the reporting policy. Cancelled/returned orders and invalid lines do not contribute eligible revenue. Records remain available for investigation and diagnostic counts.

A missing historical cost does not automatically remove valid revenue. Instead, affected cost and margin totals remain unavailable rather than pretending the cost was zero.

The fact's status-based revenue measure and the summaries' stronger reporting eligibility rules are not interchangeable.

## 10. The marts create useful summaries

**Simply:** Instead of reading thousands of receipt lines, you get daily management reports.

| Mart | What it answers |
|---|---|
| `mart_daily_revenue` | What were eligible sales, orders, and units for each day? |
| `mart_daily_region_revenue` | Where did sales happen, using historical customer regions? |

**Technically:** They aggregate reporting-eligible fact records by order date and currency. The regional mart also groups by historical customer country and region.

Currencies stay separate. Late arrivals can revise earlier totals after the fact and summaries are updated.

These are line-sales reports, not a complete payment-settlement or financial revenue-recognition system.

## 11. Tests inspect the results

**Simply:** An inspector checks the books before the report is published.

**Technically:** Checks include:

| Check | What it asks |
|---|---|
| Unique | Are keys repeated unexpectedly? |
| Not null | Do required values exist? |
| Relationships | Do references point to related records? |
| Accepted values | Do categories follow the agreed lists? |
| History checks | Are customer validity intervals consistent? |
| Reconciliation | Do facts and summaries agree with their inputs? |
| Freshness | Have source loads arrived recently enough? |

The verified local rebuild passed the selected model/source tests and separate snapshot checks.

The unchanged rerun also passed its count comparison: 10,344 fact items and 618 customer-history rows remained unchanged, with no duplicate or null fact keys. These figures describe that verified run, not permanent expected totals.

Equal counts are useful evidence, but they do not prove every individual value is identical.

## 12. Successful results are published for Streamlit

**Simply:** The inspector approves the report, then places a finished copy on the display stand.

**Technically:** After tests pass, the pipeline exports completed reporting data into versioned Parquet files:

```text
local_warehouse/reports/<version>/
```

A `CURRENT` pointer selects the latest completed version.

Streamlit reads these published files rather than opening the database while the pipeline writes. This avoids competing database locks.

If a later run fails, the last successfully published reports remain available. Check freshness before assuming a displayed report is current.

## 13. Streamlit displays the results

**Simply:** This is the shop owner's screen.

At `http://localhost:8501`, you can select dates and currency, view revenue/orders/units/AOV, compare customer regions, inspect quality indicators, and download CSV reports.

**Technically:** `dashboard/app.py` builds the interface, `dashboard/data.py` reads the published reporting version, and `dashboard/metrics.py` calculates display totals.

Reads are cached for five minutes. While the page is active, Auto-sync published reports checks for a new local publication every minute. Follow latest 30 days advances the date range automatically; turn it off to choose your own dates. Refresh data clears the reporting caches immediately. Streamlit displays results; it does not start Airflow or rebuild the warehouse.

The local app is not automatically a hosted website. A hosted app would also need access to reporting data; it cannot read this laptop's ignored local files through GitHub.

## 14. Airflow runs the process on a timetable

**Simply:** Airflow is the supervisor who says, "It is time to do yesterday's books."

The active local DAG is:

```text
chaos_ecommerce_local
```

At 10:20 AM Africa/Lagos, it processes the previous completed day. For example:

```text
December 3 run → December 2 batch
```

It generates files, runs the local pipeline, checks results, publishes reports, and invokes the email callback.

The local DAG uses one writer task because separate DuckDB writer processes can conflict. Detailed dbt progress appears inside that task's log.

The original Snowflake Cosmos DAG is preserved and paused. Cosmos is not currently splitting the local build into individual model tasks.

Airflow runs in Docker. Its PostgreSQL database stores operational run history; the e-commerce data lives in DuckDB.

## 15. What happens when something fails?

**Simply:** The supervisor retries, records the problem, and sends an alert if attempts run out.

A task has two retries: three total attempts. If processing fails before publication, that failed run's reports are not published.

Earlier committed work may still exist. The entire pipeline is not one giant transaction, even though each local RAW batch replacement is transactional.

A complete successful DAG attempts one success email. A task that exhausts its retries attempts a failure email. Notification delivery is best-effort.

The computer and Docker must be running for local scheduling and notifications. Catchup can pick up missed scheduled work when Airflow returns; retries are not what detect that the computer is online.

## The tools and their jobs

| Tool | Technical job | Everyday explanation |
|---|---|---|
| Python | Generates source data and runs loading/control scripts | The worker carrying out instructions |
| Faker | Creates pretend names, addresses, and product details | Makes the pretend shop realistic |
| pandas and PyArrow | Organize records and write/read Parquet files | Package the paperwork |
| Parquet | Stores daily source files and published reporting snapshots | The data delivery format |
| DuckDB | Stores warehouse tables and executes SQL locally | The filing cabinet and calculation engine |
| dbt and dbt-duckdb | Organize transformations, snapshot history, incremental MERGE, and data tests | The bookkeeper and inspector |
| Airflow | Schedules work, manages dependencies/retries, and records progress | The supervisor |
| Docker Compose | Starts Airflow and supporting containers consistently | Sets up the supervisor's workspace |
| PostgreSQL | Stores Airflow task/run metadata | Airflow's activity notebook |
| Redis and Celery | Queue and dispatch tasks to workers | The task-dispatch system |
| Streamlit and Altair | Display KPIs, filters, charts, and tables | The business dashboard |
| Brevo SMTP | Sends success and failure emails | The notification service |
| pytest | Checks Python behavior and selected transformation logic | Tests the implementation |
| Git and GitHub | Version and synchronize source code/documentation | The project's saved history |

## DuckDB, dbt, and Cosmos are different things

**DuckDB** stores the data and executes SQL.

**dbt** organizes the SQL, manages model dependencies, captures customer history, builds tables/views, and runs data tests. We still use it.

**Cosmos** can represent dbt models/tests as separate Airflow tasks. It remains in the original Snowflake setup. The active local DuckDB path runs dbt sequentially in one Airflow writer task to avoid process-lock conflicts.

## The technical flow in one view

```text
Python simulator
    ↓
Daily Parquet files
    ↓
Python local loader
    ↓
DuckDB RAW JSON tables
    ↓
dbt customer snapshots and transformations
    ↓
DuckDB dimensions, order-item fact, and revenue marts
    ↓
dbt model/source and snapshot data tests
    ↓
Published Parquet reporting snapshot
    ↓
Streamlit dashboard
```

Airflow schedules this flow. Docker runs Airflow. DuckDB stores and processes the warehouse data. dbt defines and checks the transformations. Streamlit displays the finished reporting results.
