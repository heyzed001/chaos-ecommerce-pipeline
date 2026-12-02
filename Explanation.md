# Understanding the Chaos E-commerce Pipeline

A plain-language guide to what this project does, what each layer contributes,
how it was built, and what its checklists mean.

**Project status covered:** original Snowflake history, the December 1 dashboard,
and the December 2, 2026 working DuckDB migration described at the end.

This guide describes the code and recorded results in this repository. The
checklists below explain the work by topic; they are not a claim that every
future project phase is finished. Checked items have an implementation or a
recorded result. Unchecked items identify remaining work or verification.
Some older README and journal entries describe an earlier point in development;
the current implementation has progressed beyond those entries.

## Contents

1. [What the project is trying to achieve](#1-what-the-project-is-trying-to-achieve)
2. [The complete journey of the data](#2-the-complete-journey-of-the-data)
3. [Terms used throughout the project](#3-terms-used-throughout-the-project)
4. [Planning the business questions](#4-planning-the-business-questions)
5. [The simulator: creating a pretend online shop](#5-the-simulator-creating-a-pretend-online-shop)
6. [Snowflake setup: preparing the destination](#6-snowflake-setup-preparing-the-destination)
7. [Ingestion and RAW: receiving the original evidence](#7-ingestion-and-raw-receiving-the-original-evidence)
8. [Schema drift: handling new source columns](#8-schema-drift-handling-new-source-columns)
9. [dbt configuration: organizing the transformation work](#9-dbt-configuration-organizing-the-transformation-work)
10. [Staging: making records consistent](#10-staging-making-records-consistent)
11. [Snapshots: remembering customer changes](#11-snapshots-remembering-customer-changes)
12. [Intermediate models: joining the pieces](#12-intermediate-models-joining-the-pieces)
13. [Dimensions: describing the sale](#13-dimensions-describing-the-sale)
14. [The fact table: recording each item sold](#14-the-fact-table-recording-each-item-sold)
15. [Revenue marts: answering business questions](#15-revenue-marts-answering-business-questions)
16. [Tests and freshness: checking the work](#16-tests-and-freshness-checking-the-work)
17. [Airflow and Docker: running the work automatically](#17-airflow-and-docker-running-the-work-automatically)
18. [Cosmos: seeing each dbt model in Airflow](#18-cosmos-seeing-each-dbt-model-in-airflow)
19. [Idempotency: safely doing the same work again](#19-idempotency-safely-doing-the-same-work-again)
20. [Notifications and logs](#20-notifications-and-logs)
21. [How the project was carried out](#21-how-the-project-was-carried-out)
22. [Files, daily commands, and moving computers](#22-files-daily-commands-and-moving-computers)
23. [What remains open](#23-what-remains-open)

## 1. What the project is trying to achieve

Imagine an online shop sending a daily bundle of customer, product, order, and
order-item information. That information is not always perfect. An order may
arrive twice, a customer may move to another region, or yesterday's sale may
only arrive today.

If you simply add every incoming amount together, you can get the wrong answer.
A duplicate can inflate sales. A customer address update can make an old sale
appear to belong to the wrong region. A missing cost can make a profit figure
look more certain than it really is.

This project creates those situations on purpose and builds a pipeline that
preserves the original data, organizes it, remembers important changes, checks
the results, and produces useful reporting tables.

Think of the project as a small shop's reporting department:

| Part | Everyday comparison | Its actual job |
|---|---|---|
| Simulator | A pretend shop producing receipts | Creates repeatable source files, including deliberate defects |
| Ingestion | A delivery clerk | Uploads files into Snowflake |
| RAW | The original receipt archive | Keeps the incoming records and their load details |
| Staging | A clerk standardizing the paperwork | Extracts fields, fixes formatting, assigns types, and removes repeated business records |
| Customer snapshot | A customer change register | Keeps older and newer versions of customer details |
| Intermediate models | A preparation desk | Connects related information and applies shared business logic |
| Dimensions and fact | An organized sales ledger | Stores descriptive information and one row per order item |
| Summary marts | Daily management reports | Adds eligible sales into daily and regional totals |
| dbt tests | An inspector | Checks that the data follows the agreed rules |
| Airflow | A supervisor with a timetable | Starts tasks in order, retries failures, and tracks progress |
| Cosmos | A detailed transformation work board | Makes individual dbt models and tests visible in Airflow |
| Docker | A packaged workspace | Runs Airflow and its supporting services in consistent containers |
| Git and GitHub | Versioned project storage | Save and synchronize code and documentation |

The data is simulated. The project demonstrates a working engineering process;
it is not connected to a real shop's checkout or payment gateway.

## 2. The complete journey of the data

```mermaid
flowchart TD
    SIM[Python simulator] --> FILES[Daily Parquet files in data/]
    FILES --> LAND[Snowflake internal landing stage]
    LAND --> RAW[RAW: original records and load metadata]
    RAW --> STG[STAGING: typed and deduplicated views]
    RAW --> INPUT[Date-controlled customer snapshot input]
    INPUT --> SNAP[SNAPSHOTS: customer version history]
    SNAP --> HIST[Intermediate customer history]
    STG --> ENRICH[Intermediate enriched order items]
    HIST --> ENRICH
    STG --> PRODUCT[Product dimension]
    HIST --> CUSTOMER[Customer dimension]
    DATE[Generated date dimension] --> FACT[Incremental order-item fact]
    PRODUCT --> FACT
    CUSTOMER --> FACT
    ENRICH --> FACT
    FACT --> RULES[Shared reporting rules]
    RULES --> DAILY[Daily revenue mart]
    RULES --> REGION[Daily regional revenue mart]
    AIRFLOW[Airflow scheduling and Cosmos orchestration] -. coordinates .-> SIM
    AIRFLOW -. coordinates .-> LAND
    AIRFLOW -. coordinates .-> SNAP
    AIRFLOW -. coordinates .-> FACT
    AIRFLOW -. coordinates .-> DAILY
```

Data moves through the solid arrows. Airflow coordinates that work; it does not
replace the Snowflake tables. dbt tells Snowflake what SQL to execute. Cosmos
turns the dbt dependency map into Airflow tasks.

There are four Snowflake schemas in the setup: `RAW`, `STAGING`, `SNAPSHOTS`,
and `MARTS`. A schema is a named area inside a database. Intermediate views
share `STAGING`; there is no separate `INTERMEDIATE` schema in this project.

## 3. Terms used throughout the project

| Term | Plain meaning | Example here |
|---|---|---|
| Entity | A kind of thing being recorded | A customer, product, order, or order item |
| Row or record | One entry in a dataset | One product in a daily product file |
| Column or field | One detail about that entry | `product_id`, `quantity`, or `email` |
| Natural key | The source's identifier for a thing | `customer_id` or `order_item_id` |
| Surrogate key | A warehouse identifier made for joining tables | `customer_key` identifies a particular customer version |
| Grain | Exactly what one row represents | One fact row represents one order item, not a whole order |
| Batch | One delivery of source data | The four files labelled `2026-11-09` |
| Deduplicate | Choose one business record from repeated copies | Keep one row per `order_id` in staging |
| Incremental | Process selected changes rather than recreate the whole result | Update or insert selected order items into the fact |
| Backfill | Load older dates that are missing | Load the initial October 5 to November 3 history |
| Replay | Process historical inputs in chronological order | Snapshot each loaded customer day from oldest to newest |
| View | A saved query | Staging views show the result of querying RAW |
| Table | A stored result | The dimensions and revenue summaries |
| Ephemeral model | SQL inserted into another model's query | `revenue_line_items` does not create its own Snowflake table |
| DAG | A task dependency map with no circular dependencies | Load RAW before snapshotting customers and building models |
| Manifest | dbt's project map | Lists models, tests, configuration, and dependencies for Cosmos |

### Three dates that must not be confused

An order can be placed on November 5, delivered in the November 8 source batch,
and loaded into Snowflake on November 9.

- **Order time** says when the business activity happened.
- **Batch date** says which source delivery contained the record.
- **Load time** says when this pipeline received it in Snowflake.

Revenue is grouped by order date. RAW replacement uses batch date. Freshness
uses load time. Customer history uses the source version's effective timestamp.
These dates serve different purposes.

## 4. Planning the business questions

Before building tables, the project identified the questions the business would
want answered. These are written in [docs/business_questions.md](docs/business_questions.md).

The main questions are:

1. How much eligible revenue was generated each day?
2. Which customer regions generated that revenue?
3. Which products sold the most units or generated the most revenue?
4. Did repeated source records inflate the answer?
5. Does an old order still use the customer's region at the time of the order?

The business-question document describes some proposed output names. The actual
implemented summary tables are `mart_daily_revenue` and
`mart_daily_region_revenue`. There is no `mart_product_performance` model yet.

### Planning checklist explained

- [x] **Define the source entities.** Decide which information describes people,
  products, order headers, and individual lines. This prevents mixing different
  kinds of records in one table.
- [x] **Define the fact grain.** One row represents one order item. An order with
  three products normally has three fact rows.
- [x] **Define historical customer reporting.** A sale uses the customer version
  valid when the order was placed, rather than today's address.
- [x] **Build daily and regional revenue outputs.** The two current summary
  marts implement these questions with documented eligibility rules.
- [ ] **Build the dedicated product-performance mart.** The fact and product
  dimension provide the foundation, but a named product summary/ranking model
  still needs to be written.
- [ ] **Implement every proposed metric as a stored column.** For example,
  average order value can be calculated from current revenue and order counts,
  but it is not stored as an AOV column in the existing marts. Regional unique
  customer counts are also not an implemented summary measure.

## 5. The simulator: creating a pretend online shop

The `simulator/` folder is the source system for this project. It creates a
pretend shop so the pipeline can be exercised without depending on a real
company's data.

### What each simulator file does

| File | Responsibility |
|---|---|
| `simulator/config.py` | Holds settings, repeatable random-number helpers, stable IDs, and money rounding |
| `simulator/generators.py` | Builds customers, products, orders, customer changes, product changes, and daily arrivals |
| `simulator/chaos.py` | Makes deliberate defects and records their counts and sample affected keys |
| `simulator/generate.py` | Reads command-line options, creates daily datasets, and writes files and chaos logs |
| `simulator/__init__.py` | Makes the folder a Python package so module commands work |
| `simulator/test_simulator (1).py` | Tests simulator behavior and repeatability |

The default configuration has a master seed of `42`, 500 customers, 200
products, and a range of 40 to 90 newly generated orders per logical day.
Arrivals, duplicates, and delays mean a delivered file's row count can differ
from that simple daily order range.

### Why repeatability matters

Random-looking data does not have to change every time. The simulator combines
the seed with stable identifiers and dates to choose its values. With the same
code, settings, and seed, regenerating a day produces the same logical records.

It does not need yesterday's output to create today's files. Customer and product
histories can be reconstructed from the configuration. This is why the simulator
does not need a separate progress checkpoint just to continue tomorrow.

The history anchor and history window must remain consistent. Moving that
window or changing the seed changes the generated business history. That would
be a different input dataset, not a fair unchanged-data rerun.

### The deliberate defects

| Situation | Everyday explanation | What it exercises |
|---|---|---|
| Same order repeated in one file | The shop sends the same receipt twice | Staging deduplication |
| Order sent again in the next batch | Yesterday's receipt is delivered again today | Stable keys and incremental MERGE |
| Late arrival | A November 5 receipt only arrives on November 8 | Arrival-aware reprocessing |
| Missing email or phone | A customer has incomplete contact details | Null handling and flags |
| Negative quantity | A line says the customer bought minus two items | Invalid-value flags and reporting exclusions |
| Wrong header total | The receipt total disagrees with its lines | Preserving evidence and using explicit line-based reporting rules |
| Extra source column | The shop begins sending `loyalty_tier` | Schema drift handling |
| Customer moves region | A legitimate change of address | Customer version history and historical joins |
| Product repricing | A legitimate catalogue change | Current product descriptions versus historical line costs |

Customer moves and repricing are legitimate changes, so they are not removed by
the simulator's `--chaos-free` option.

### Files produced for a day

```text
data/
  customers/2026-11-09.parquet
  products/2026-11-09.parquet
  orders/2026-11-09.parquet
  order_items/2026-11-09.parquet
  _chaos_log/2026-11-09.json
```

Parquet is a compact column-oriented file format that carries type information.
It is not designed to open like a normal text file. The simulator can also write
CSV for inspection, but the ingestion implementation uses Parquet.

Customers and products are daily snapshots of their available state. Orders and
order items represent the records delivered in that batch, including late or
repeated records. RAW therefore contains many legitimate daily customer entries;
that is different from an accidental duplicate load of the same batch.

### Simulator checklist explained

- [x] **Generate all four source datasets.** This gives the downstream joins
  enough related information to describe a sale.
- [x] **Make reruns repeatable.** Stable source records and event IDs make
  debugging and idempotency checks meaningful.
- [x] **Inject configurable defects.** Defect rates can be adjusted rather than
  editing the generation logic each time.
- [x] **Record a daily chaos log.** The JSON file records injected defect counts,
  a sample of affected keys, and descriptions of those defects. It is not an
  Airflow progress log or a complete list of every affected row.
- [x] **Generate an initial 30-day window.** The recorded initial window was
  October 5 through November 3, 2026, inclusive.
- [x] **Make customer changes visible in that window.** The history settings
  concentrate changes where snapshot behavior can be demonstrated.

The journal's initial 30-day measurement recorded 2,330 order rows, 5,747 line
items, and 79 customers with multiple historical versions. These are historical
measurements for that configuration, not promises of the same counts in every
later batch.

## 6. Snowflake setup: preparing the destination

Snowflake is where the uploaded data and transformed results live. Its SQL
queries do the warehouse processing; the laptop tells it what work to perform.

The setup reference in this repository is [OTHER/01_setup.sql](OTHER/01_setup.sql).
Earlier conversation references to `ingestion/setup.sql` describe an older
location, not the current setup file path.

| Setup object | What it means here |
|---|---|
| Database `ECOMMERCE` | The main container for this project's warehouse data |
| Schemas | Named areas separating RAW, staging, customer history, and marts |
| Warehouse `ECOMMERCE_WH` | The computing power used to run SQL; it is not the table storage itself |
| Role `ECOMMERCE_ROLE` | The set of permissions the pipeline uses |
| Pipeline user | An account that can authenticate and use the granted role |
| Parquet file format | Instructions for Snowflake to interpret uploaded Parquet files |
| CSV file format | A setup definition for CSV parsing; the current loader still uses Parquet |
| Internal stage `STG_LANDING` | A temporary landing area for uploaded files before loading tables |
| Resource monitor | A configured usage control to notify or suspend the warehouse at defined credit thresholds |

### Snowflake setup checklist explained

- [x] **Define the warehouse.** The setup uses a small warehouse, automatic
  resume, and suspension after inactivity. These settings avoid keeping idle
  compute running unnecessarily.
- [x] **Separate the schemas.** Original evidence, cleaned views, snapshot
  history, and reporting tables have different jobs and belong in named areas.
- [x] **Define and grant the pipeline role.** Logging in is not enough; the
  pipeline also needs permission to use compute and create or read its objects.
- [x] **Define file formats and a landing stage.** Uploading a file and loading
  its contents into a table are separate operations.
- [x] **Include usage controls.** The setup defines a resource monitor with
  notification and suspension thresholds.
- [x] **Include a smoke test.** A small temporary test table is created, written,
  read, and dropped using the pipeline role. The stage is also listed. This is
  a practical check that the grants work.

The role/stage setup was performed in Snowflake during the project. Normal daily
operation does not require repeating the complete administrative setup. A fresh
account does need the required objects and grants. The setup reference is not
automatically executed by the daily DAG.

## 7. Ingestion and RAW: receiving the original evidence

Ingestion moves the generated files from the laptop into Snowflake.

### Main ingestion files

| File | What it does |
|---|---|
| `ingestion/connection.py` | Loads configuration and opens a Snowflake connection; supports password or key-pair settings |
| `ingestion/sql.py` | Builds the CREATE TABLE, PUT, DELETE, COPY, discovery, and count statements |
| `ingestion/load.py` | Runs the loading process, verification report, and ingestion-only idempotency check |
| `ingestion/check_idempotency.py` | Captures and compares before/after warehouse counts around a full pipeline rerun |
| `ingestion/test_ingestion.py` | Checks loader and SQL behavior without a real warehouse load |
| `ingestion/test_review_regressions.py` | Checks previously found edge cases so they do not return unnoticed |

### How one entity's daily load works

1. Find that entity's Parquet file for the requested date.
2. Upload it to the internal stage with `PUT`, replacing the same staged file
   when necessary.
3. Start a database transaction.
4. Delete that entity's existing rows for the requested `_batch_date`.
5. Load the staged file with `COPY INTO`.
6. Commit the replacement if it succeeds, or roll back that entity's replacement
   if it fails.

This is **replacement of one entity's batch**, not replacement of the entire
RAW table. Other dates remain present.

`FORCE = TRUE` tells Snowflake to read the staged file even if its filename was
loaded before. This is necessary because the loader has taken responsibility
for removing and replacing the batch. `ON_ERROR = ABORT_STATEMENT` avoids
silently accepting a load that skipped malformed rows.

Each entity has its own transaction. If customers committed and products then
failed, the customer replacement is already committed. A rerun is the recovery
mechanism; there is no single transaction spanning all four entities and every
dbt model.

### What a RAW table contains

| Column | Why it is kept |
|---|---|
| `_record` | The complete original source row as a Snowflake VARIANT object |
| `_event_id` | Identifies that emitted source event |
| `_batch_date` | Identifies the delivery being loaded or replaced |
| `_source_file` | Shows which uploaded file provided the row |
| `_loaded_at` | Shows when Snowflake loaded the row |

RAW is deliberately not the final reporting table. It keeps mistakes and
repeated business records so the original delivery can be investigated later.
Business IDs can repeat in RAW. `_event_id` has a different purpose: the RAW
tests expect emitted events not to be accidentally loaded twice.

### Ingestion checklist explained

- [x] **Load credentials from local configuration.** Real account values are
  supplied through environment variables, not embedded in Python files.
- [x] **Upload files and COPY them into RAW.** Files on the laptop do not appear
  in Snowflake simply because they were generated.
- [x] **Create RAW tables when needed.** The loader defines its four RAW tables
  if they do not already exist, assuming infrastructure and permissions exist.
- [x] **Replace a reloaded batch safely.** DELETE and COPY are transactional for
  each entity, preventing a failed COPY from leaving that entity's old batch
  deleted.
- [x] **Retain original evidence and load metadata.** This allows a suspicious
  reporting row to be traced back to the source delivery.
- [x] **Provide verification commands.** The loader can report totals and
  per-batch counts, or print planned SQL with `--dry-run`.
- [ ] **Treat every partial source delivery as a hard error in normal loading.**
  The current normal loader reports missing entity files and skips missing
  files; this is not a complete four-file delivery contract. The dedicated
  ingestion idempotency check does require all four files.

## 8. Schema drift: handling new source columns

Schema drift means the source changes the shape of its data. For example,
orders originally contain ten business fields, and later gain `loyalty_tier`.

Two possible designs were considered:

| Design | What happens when a source field is added |
|---|---|
| Typed RAW columns with table evolution | The RAW table structure must be changed manually or through an evolution feature |
| A VARIANT object holding the source row | The extra field can be retained inside `_record` without creating another RAW table column |

**This project chose VARIANT in RAW.** It preserves what arrived without making
every source change an immediate table-definition change.

That does not mean every new source field automatically becomes a cleaned
staging column or a report measure. The source field can exist inside `_record`
while staging continues to expose only the fields deliberately selected in SQL.

`loyalty_tier` is explicitly extracted in `stg_orders`. A different new field
would remain in RAW until the staging and downstream models were updated.
Adding a field also does not protect the pipeline from every possible drift:
a changed value type can still fail a staging cast or a business test.

### Schema drift checklist explained

- [x] **Choose and document VARIANT versus evolving RAW columns.** This is an
  architectural decision, not just a Snowflake switch.
- [x] **Retain added fields in RAW.** COPY reads the whole Parquet row into
  `_record`, instead of naming each business field.
- [x] **Provide a controlled simulator drift option.** A configured cutover
  date can introduce `loyalty_tier`.
- [x] **Record a drift load demonstration.** The journal records a November 4
  drift batch loaded without changing the RAW table definition.
- [ ] **Automatically expose arbitrary new fields throughout reporting.** This
  is intentionally not implemented; downstream field adoption is deliberate.
- [ ] **Certify every drift scenario.** The recorded added-column example does
  not prove that incompatible types, renamed fields, and missing required
  fields are all handled automatically.

## 9. dbt configuration: organizing the transformation work

dbt organizes the SQL that transforms warehouse data. It runs that SQL in
Snowflake. It does not replace the ingestion script or generate the source files.

### What the main dbt files do

| File or area | Purpose |
|---|---|
| `dbt_project/dbt_project.yml` | Names the project, locates its folders, and sets model materializations, schemas, and business variables |
| `profiles.yml.example` | A connection template using environment-variable references |
| Local `profiles.yml` | A machine's working connection configuration; ignored by Git |
| `load_env.ps1` | Loads root environment settings into the current PowerShell process |
| `packages.yml` | Declares shared dbt packages, currently `dbt_utils` |
| `package-lock.yml` | Records resolved dbt package versions |
| `models/staging/_sources.yml` | Declares RAW sources, source tests, and freshness rules |
| `_staging.yml`, `_intermediate.yml`, `_marts.yml` | Describe model columns and declare their tests |
| `macros/` | Contains reusable SQL-generating helpers |
| `snapshots/` | Defines customer change tracking |
| `tests/` | Contains custom SQL data tests and offline Python checks |
| `analyses/` | Holds investigation SQL, such as queries showing address changes |
| Generated `target/` and `logs/` | Hold compiled artifacts, results, and execution logs; these are not authored models |

`_sources.yml` is an address book and a set of checks. It tells dbt where
`source('raw', 'orders')` points. It does not itself clean or transform orders.
The `.sql` model files perform those transformations.

### What macros mean

A macro is a reusable instruction that writes SQL. It avoids repeating the
same tricky rule in many files. There is no separate required "micro" folder
in this project.

| Macro file | Shared rule |
|---|---|
| `source_types.sql` | Convert source date and timestamp representations consistently |
| `generate_schema_name.sql` | Use the intended schema names and prefix non-dev/prod target schemas |
| `customer_snapshot.sql` | Select a dated customer input and validate snapshot safety |
| `date_dimension_bounds.sql` | Validate the generated calendar bounds |
| `fact_incremental_filter.sql` | Decide which order items need incremental reprocessing |
| `revenue_summary_columns.sql` | Keep the revenue and diagnostic calculations consistent across summary marts |

### dbt setup checklist explained

- [x] **Configure the Snowflake profile.** dbt needs the account, warehouse,
  database, role, and authentication settings before it can connect.
- [x] **Keep credentials out of committed profiles.** Templates contain
  references such as `env_var(...)`, not real passwords.
- [x] **Install dbt packages with `dbt deps`.** `dbt_utils` supplies reusable
  helpers such as stable surrogate-key generation and composite uniqueness tests.
- [x] **Configure model folders and materializations.** Staging/intermediate
  models are mainly views, dimensions/summaries are tables, and the fact is
  incremental. Two models are ephemeral.
- [x] **Centralize important variables.** Calendar boundaries, excluded revenue
  statuses, and the eight-day lookback are project settings.
- [x] **Check configuration and connection when needed.** `dbt debug` checks
  configuration and connectivity; it does not build the full pipeline.

A terminal and the VS Code dbt extension can have different environments.
Loading variables in one terminal does not automatically give those variables
to an editor process that was already running. That explained the earlier
`SNOWFLAKE_ACCOUNT not found` editor issue.

## 10. Staging: making records consistent

Staging turns the flexible RAW records into predictable business columns. Think
of it as rewriting receipts into a standard format before doing the accounts.

There is one staging SQL model for each source entity:

| Model | Main result |
|---|---|
| `stg_customers` | Latest known customer details, with missing-contact flags |
| `stg_products` | Latest known product catalogue details |
| `stg_orders` | One selected version of each order header |
| `stg_order_items` | One selected version of each order item |

These models are views. Rebuilding them defines the saved queries; selecting a
view reads the underlying data. They are not copies of every historical source
version. Complete daily customer history is still present in RAW and captured
separately through snapshots.

### Staging checklist explained

- [x] **One staging model per source table.** Each entity gets a clear cleaning
  point instead of mixing all transformations into one large query.
- [x] **Use consistent snake_case names.** A name such as `order_placed_at`
  follows the same naming style as `customer_id`.
- [x] **Cast types.** Money becomes fixed-precision numeric values, quantities
  become integers, and date/timestamp helpers handle the source encodings.
- [x] **Normalize text.** Spaces are trimmed, some categories and emails are
  lowercased, and currency codes are uppercased.
- [x] **Deduplicate with `ROW_NUMBER()`.** Rows are grouped by the natural key,
  ordered so the preferred version comes first, and only that row is retained.
- [x] **Use stable winner ordering.** Customers/products/orders use source
  version times, batch dates, and event IDs. Order items use batch date and
  event ID. A new ingestion timestamp alone does not change the winning row.
- [x] **Handle nulls and invalid values deliberately.** Blank strings become
  NULL where appropriate. Missing customer contacts are kept and flagged.
  Negative quantities remain visible rather than being changed to positive.
- [x] **Declare `unique` and `not_null` tests on keys.** Cleaning logic is backed
  by checks rather than an assumption that it always produces valid keys.

A `not_null` test on quantity only says a quantity exists. It does not say that
the quantity is positive. Incompatible strict numeric/boolean casts can fail;
some unsuccessful date conversions become NULL and are caught by required-field
tests. This project does not silently repair every bad value.

## 11. Snapshots: remembering customer changes

Suppose a customer lived in Lagos on October 10 and moved to Ashanti on October
31. If the customer table only keeps today's address, an October 10 order might
later be counted as an Ashanti sale. That changes the story of the past.

The customer snapshot solves this by keeping multiple versions. This is called
**Slowly Changing Dimension Type 2**, usually shortened to **SCD Type 2**.

An illustrative customer history looks like this:

| Customer | Region | valid_from | valid_to | is_current |
|---|---|---|---|---|
| CUST-EXAMPLE | Lagos | October 1 | October 31 at 02:00 | false |
| CUST-EXAMPLE | Ashanti | October 31 at 02:00 | NULL | true |

`valid_from` means the version applies starting at that time. `valid_to` means
it stops applying at that time. NULL `valid_to` identifies an open version;
the intermediate history model exposes `is_current` explicitly.

### Files involved

- `snapshots/snap_customers.yml` defines the dbt timestamp snapshot.
- `int_customer_snapshot_input.sql` supplies its customer rows.
- `customer_snapshot.sql` selects the requested batch and runs safety checks.
- `int_customer_history.sql` exposes the captured versions in a consistent form.

The snapshot uses `customer_id` to identify the customer and source `updated_at`
to recognize a new version. It does not create a new version merely because
the same record was reloaded at a different time.

### Why the initial historical replay mattered

Loading 30 days into RAW and then snapshotting only the latest state does not
recover every intermediate address. The project therefore introduced a
`customer_snapshot_date` variable. Initial historical batches were processed
oldest to newest so the snapshot could observe those changes in order.

Airflow continues that design by passing the daily batch date to the snapshot
and to the later transformations. The input model is ephemeral, so an old replay
date does not remain stuck in a persistent dated view.

### Customer-history checklist explained

- [x] **Create a customer snapshot.** Store changes instead of overwriting the
  only customer record.
- [x] **Expose validity fields.** Downstream models can identify current and
  historical versions using explicit dates and `is_current`.
- [x] **Support chronological replay.** The date variable allows already loaded
  history to be captured one day at a time.
- [x] **Guard snapshot input.** Empty input, invalid keys/timestamps, and
  backward-moving customer versions are rejected.
- [x] **Verify historical changes.** Offline boundary tests and recorded live
  snapshot/build runs were carried out. A read-only investigation query is in
  `analyses/verify_customer_address_changes.sql`.
- [x] **Avoid automatic history resets.** The pipeline does not silently drop
  the snapshot to get around a failed historical replay.
- [ ] **Automatically infer hard deletes or unchanged-timestamp corrections.**
  Missing customers are not automatically treated as deleted history, and a
  timestamp strategy depends on the source advancing `updated_at` when tracked
  details change.

Once newer history has been captured, blindly replaying an older batch can be
rejected. A safe current-batch retry and a reconstruction of all history are
different operations.

## 12. Intermediate models: joining the pieces

Intermediate models prepare information that is too involved to repeat in every
report. These live in `models/intermediate/`.

| Model | What it contributes |
|---|---|
| `int_customer_snapshot_input` | Selects the right customer source state for the snapshot; ephemeral |
| `int_customer_history` | Makes captured versions and their validity intervals available to joins |
| `int_order_items_enriched` | Combines each item with order, product, and historical customer information |

For an item, the enriched model can answer: which order did it belong to, when
was that order placed, what was the product, and where did the customer live
at that time?

It uses left joins so missing matches remain visible as flags rather than
quietly deleting the sale from the result. Tests help detect invalid joins or
unexpected missing relationships.

### Intermediate checklist explained

- [x] **Join order items to orders.** An item gets the customer, order time,
  status, currency, and payment method from its header.
- [x] **Join product descriptions.** An item gets current product descriptors
  such as category and brand.
- [x] **Choose the customer version at order time.** The join uses
  `valid_from <= order time < valid_to`, allowing the current open version.
  An order exactly at a move time belongs to the new version.
- [x] **Calculate shared amounts.** Gross line amount, charged line cost,
  margin, and status-eligible revenue are calculated here.
- [x] **Flag problems.** Missing orders/products/history, invalid quantities,
  and missing historical costs remain identifiable.
- [x] **Protect one-row-per-item behavior.** Tests check that the joins do not
  multiply or drop order items unexpectedly.

The cost used for a historical sale comes from the order line's `unit_cost`.
Using today's catalogue cost would change yesterday's margin whenever a
product was repriced.

## 13. Dimensions: describing the sale

A dimension provides descriptive information around a numeric event. The fact
records the sale; dimensions describe the customer, product, and date.

### `dim_date`

This is a generated calendar, not a list of dates found in orders. It includes
dates even if no order occurred on them. Its default inclusive range is January
1, 2024 through December 31, 2028: 1,827 dates.

Its stable key is `YYYYMMDD`; November 9, 2026 becomes `20261109`. Other fields
describe month, quarter, year, ISO week/weekday, weekends, period boundaries,
and leap-year properties. The calendar does not assume a national holiday or
fiscal-calendar policy.

### `dim_product`

This describes the latest known products. It is a **Type 1** dimension: the
current product description replaces the previous description in this output.
Its stable surrogate key is generated from `product_id`.

It does not keep a Type 2 catalogue history. Historical order-line prices and
costs are preserved separately in the fact.

### `dim_customer`

This is built from the captured customer history, so it contains both closed
and current versions. Its surrogate key is generated from `customer_id` and
the version's `valid_from` timestamp.

One customer can therefore have multiple customer keys. That is expected:
the keys distinguish the customer's versions. Mutable address text and reload
timestamps are not used to define those keys.

### Dimension checklist explained

- [x] **Build a calendar dimension.** Reports can use consistent date attributes
  instead of repeatedly calculating them.
- [x] **Build a product dimension.** Facts can reference one product description
  through a stable key.
- [x] **Build the customer dimension from the snapshot.** Historical reporting
  uses captured versions, not only current staging customers.
- [x] **Use repeatable surrogate keys.** Rebuilding dimensions with unchanged
  inputs does not arbitrarily renumber their rows.
- [x] **Test the right kind of uniqueness.** Customer version keys must be
  unique; the natural `customer_id` is allowed to repeat across versions.

## 14. The fact table: recording each item sold

`fct_order_items` is the central reporting ledger. Its grain is **one row per
`order_item_id`**.

It contains identifiers and dimension keys, quantities and money amounts,
order information, source metadata, and quality flags. Keeping flags in the
fact lets an analyst explain excluded or incomplete records later.

### Incremental MERGE, in everyday language

On the first build, dbt creates the fact table. On later builds it selects
candidate records and asks Snowflake to MERGE them by `order_item_id`:

- If the item key is new, insert the row.
- If the item key already exists, update that row.

This is different from appending every incoming record. Re-delivering the same
business item should not automatically create another fact row.

### Why a lookback window is needed

An order may arrive several days after it happened. The project reprocesses an
eight-day arrival-batch window by default, covering the simulator's configured
delay plus resend behavior.

The lookback is not the only way an item becomes eligible for processing. The
filter also includes unseen item IDs, recent source load changes, changed
dimension keys, and changed revenue eligibility. An old business date alone
does not disqualify a newly arriving item.

MERGE is allowed to match old target rows. Restricting the target to only recent
dates could cause an older existing item to be treated as a new row.

### Fact checklist explained

- [x] **Build the incremental fact.** Avoid recreating the whole fact for every
  normal run while retaining correct insert/update behavior.
- [x] **MERGE on a stable unique business key.** The matching key is
  `order_item_id`, not a new random ID generated during loading.
- [x] **Include a lookback.** Revisit recent arrivals so delays are handled.
- [x] **Include older unseen IDs and tracked corrections.** Late data is not
  handled only by checking whether the order date is recent.
- [x] **Join the historically valid customer version.** Old sales keep their
  original customer geography.
- [x] **Retain actual line prices and costs.** Current product repricing does
  not rewrite the historical charged cost.
- [x] **Keep flags and source details.** Suspicious amounts can be investigated.
- [ ] **Automatically propagate source deletions or every possible rule change.**
  The incremental model does not remove disappeared source IDs automatically.
  Some changes require an intentional fact full refresh.

Rebuilding the fact and resetting the customer snapshot are separate actions.
A fact full refresh does not recover customer versions that were never captured.

## 15. Revenue marts: answering business questions

A mart is an output designed for a particular analysis. The detailed fact
contains the ledger; these marts contain useful grouped totals.

### The implemented summaries

| Model | One row represents | Main purpose |
|---|---|---|
| `mart_daily_revenue` | One order date and currency | Daily eligible sales and diagnostic totals |
| `mart_daily_region_revenue` | One order date, currency, customer country, and historical region | Regional eligible sales and diagnostic totals |

Both are rebuilt from the current fact. A late-arriving sale can therefore
update an earlier day's totals after the fact MERGE and summary rebuild.

### Shared reporting rules

`revenue_line_items` is an ephemeral model applying the common reporting
policy. `revenue_summary_columns.sql` supplies the same aggregate calculations
to both summaries.

A reportable line must have an eligible status, a matching order, positive
quantity, non-negative relevant monetary fields, and consistent line arithmetic.
Cancelled and returned orders do not contribute eligible revenue.

For example, two items at NGN 10,000 each with a NGN 1,000 line discount produce
NGN 19,000 in line revenue. A shipping fee is not added to this line-based
revenue measure. A repeated copy of the same item should not make it NGN 38,000.

Important reporting choices are:

- Bad or excluded records remain in diagnostic counts instead of disappearing
  without explanation.
- Missing cost does not automatically remove a valid sale's revenue. It makes
  the affected group's cost and margin NULL when a usable total cannot be
  certified, and a diagnostic count identifies the problem.
- Regional geography comes from the fact's historical customer version key.
- Unknown customer geography remains in a NULL geography group rather than
  being lost through an inner join.
- Currencies remain separate. No currency conversion is implemented. The
  current accepted-value contract is NGN.
- Summary rows represent observed date/currency groups. A calendar dimension
  exists, but these summaries do not automatically fill every empty date with zero.

`fct_order_items.revenue_amount` is a status-based measure. The summary reporting
policy adds stronger validity checks. Summing the fact's revenue column without
those rules is not necessarily equivalent to the summary marts.

These are order-line sales measures, not a payment-settlement system or a
complete financial revenue-recognition process. A bad source header total is
not silently rewritten; the summaries use their documented line-based rules.

### Reporting checklist explained

- [x] **Build one or two summary marts.** Daily and daily-regional outputs exist.
- [x] **Define what counts as revenue.** Excluded statuses and invalid line
  conditions have explicit treatment.
- [x] **Use one shared policy.** The daily and regional reports should not
  calculate sales using different rules.
- [x] **Preserve historical region reporting.** Customer moves do not reassign
  older orders to the customer's current region.
- [x] **Test reconciliation.** Tests compare daily versus regional results and
  check arithmetic and grouping grain.
- [ ] **Build the planned product-ranking output.** Product-level reporting can
  be added using the existing fact/dimension and the shared eligibility policy.
- [ ] **Complete all proposed business metrics.** AOV and unique-customer
  measures need deliberate definitions and implementation where requested.

## 16. Tests and freshness: checking the work

There are different kinds of checks, and they answer different questions.

### Generic dbt tests

| Test | Question it asks | Example |
|---|---|---|
| `unique` | Does the same key appear more than once? | Each fact `order_item_id` appears once |
| `not_null` | Is a required value missing? | Every required order key exists |
| `relationships` | Does a reference point to a real related record? | A fact product key points to `dim_product` |
| `accepted_values` | Is the value in the agreed list? | Order status and currency follow the contract |
| Composite uniqueness | Is the complete grouping combination unique? | One daily summary row per date/currency |

Not every column should be non-null. Missing contacts, optional loyalty tiers,
open-ended customer validity dates, missing historical costs, and unknown
geography are handled according to their meanings.

An accepted-values test does not replace a not-null test on a required field.
A uniqueness test also does not prove that a record contains the correct amount.

### Custom SQL tests

These are queries expected to return no failing rows.

| Test file | What it protects |
|---|---|
| `customer_history_one_current.sql` | Exactly one current customer version |
| `customer_history_valid_intervals.sql` | Valid, consecutive customer history intervals |
| `customer_history_covers_loaded_versions.sql` | Loaded customer versions were captured instead of reduced to only the latest one |
| `enriched_preserves_item_count.sql` | Enrichment did not duplicate or drop order items |
| `dim_date_expected_range.sql` | The calendar covers the configured dates |
| `dim_date_calendar_integrity.sql` | Calendar continuity, keys, and date attributes are consistent |
| `fct_order_items_complete.sql` | Source/enriched items and fact values reconcile |
| `fct_order_items_customer_time.sql` | A fact uses the customer version valid at order time |
| `revenue_summary_arithmetic.sql` | Revenue summary arithmetic follows the reporting rules |
| `revenue_region_matches_daily.sql` | Regional and daily summaries reconcile |

### Offline Python checks

Python tests can exercise generation logic, SQL builders, snapshot guards,
incremental filters, reporting rules, and notification code without loading a
real warehouse. Tests using mocks replace network delivery or database calls
with controlled stand-ins.

They are useful for catching implementation mistakes quickly, but a mocked
connection cannot prove real Snowflake permissions or live warehouse data.

### Source freshness

Freshness asks whether the latest source load is recent enough. The source
configuration warns after 24 hours and errors after 48 hours, using `_loaded_at`.

It answers "has this pipeline received data recently?" A newly reloaded old
batch can have a fresh load timestamp, so this is not proof that the source's
business events are recent. Freshness is a separate command/task, not something
automatically covered by every `dbt build` or `dbt test`.

### Quality checklist explained

- [x] **Generic key and relationship checks.** Declared across the models and
  customer snapshot where the rule makes sense.
- [x] **Custom history, calendar, fact, and summary checks.** These protect
  business behavior that a simple key test cannot verify.
- [x] **Freshness warnings and errors.** Explicit thresholds detect stale loads.
- [x] **Offline checks.** Regression tests cover several previously found edge
  cases and transformation rules.
- [x] **Recorded live daily test execution.** The Cosmos run on November 10
  completed all 64 Airflow tasks successfully.
- [ ] **Claim all declared tests run in every daily build.** The project has
  320 declared tests in its recorded parse: 310 generic and 10 singular. The
  daily selection covers 309 tests; the snapshot-only test definitions are
  outside that model-build selection. `dbt snapshot` is not the same command
  as executing all snapshot data tests.
- [ ] **Claim a green pipeline proves every possible business rule.** Passing
  the implemented checks establishes those checks, not every future quality
  requirement.

The 64 successful Airflow tasks are not 64 SQL data tests. A Cosmos test task
can execute several dbt tests, and the count includes non-dbt tasks too.

## 17. Airflow and Docker: running the work automatically

Before orchestration, generation, ingestion, snapshots, and builds were manual
commands. Airflow puts them on a timetable and records what happened.

Docker supplies the environment in which Airflow runs. Snowflake remains the
remote warehouse; the Docker PostgreSQL database stores Airflow's operational
history, not the e-commerce reporting tables.

### Docker services

| Service | Job |
|---|---|
| `airflow-apiserver` | Serves the Airflow dashboard and API |
| `airflow-scheduler` | Decides which runs and tasks are ready |
| `airflow-dag-processor` | Reads DAG definitions and handles related processing, including callback logs |
| `airflow-worker` | Executes the queued pipeline tasks |
| `airflow-triggerer` | Supports deferred/asynchronous waiting used by Airflow features |
| `postgres` | Stores Airflow run/task metadata |
| `redis` | Supports the Celery task queue |

The `airflow-init` service performs initialization; it is not an eighth service
that needs to remain running after successful initialization.

### The daily task sequence

```text
validate_configuration
  -> prepare_dbt
  -> capture_counts
  -> generate_data
  -> load_raw
  -> check_source_freshness
  -> test_raw_sources
  -> snapshot_customers
  -> build_models [Cosmos model and test tasks]
  -> verify_counts
  -> DAG success callback
```

| Task | Plain-language action |
|---|---|
| `validate_configuration` | Check settings, required mounted files, and whether the chosen date is allowed |
| `prepare_dbt` | Restore the shared dbt package dependency |
| `capture_counts` | Save a before-rerun baseline if the optional count check is enabled |
| `generate_data` | Create the four source files and daily chaos log |
| `load_raw` | Upload and replace the requested RAW batches |
| `check_source_freshness` | Check recent load timestamps |
| `test_raw_sources` | Run RAW source data tests without repeating source freshness |
| `snapshot_customers` | Capture new customer versions for this batch date |
| `build_models` | Run individual Cosmos model/test tasks in dependency order |
| `verify_counts` | Compare the after-rerun counts if the optional check is enabled |
| Success callback | Send one completion email after the whole DAG succeeds |

### What the schedule means

The schedule is `20 10 * * *`: daily at **10:20 AM Africa/Lagos**.

It processes the preceding interval's completed calendar date. The November 10
run processes the November 9 batch. November 10 data is normally generated by
the November 11 run. This is an intentional completed-day batch design.

The daily DAG starts after the initial manual history window: its configured
start is November 4, 2026. Manual dates must be completed days from November 4
onward. Older customer snapshot replays need the separate historical procedure.

### Retries, catchup, and task dependencies

- A task has **two retries**, meaning up to **three total attempts**.
- Retry delay is two minutes.
- Individual task execution timeout is 30 minutes; the DAG timeout is two hours.
- Only one batch run is active at once.
- Up to four tasks within a run may be active concurrently.
- Data-processing tasks retain previous-run dependencies. New Cosmos tasks
  explicitly allow their first instance without historical task records.
- Optional count checks and the new RAW-test task do not wait for historical
  instances that never existed.

Catchup means missed scheduled intervals can be picked up when the scheduler
returns. It is different from retrying a failed task. Airflow does not use task
retries to detect that the computer has come online.

If the computer is off, or Docker Desktop's Linux engine is stopped, the local
Airflow scheduler and worker cannot run. Previously stored Snowflake data still
exists remotely. On return, Docker and the Airflow services must be available
before catchup can proceed.

### Orchestration checklist explained

- [x] **Create a DAG with ordered steps.** Transformations wait for ingestion
  and customer history instead of racing ahead.
- [x] **Schedule daily completed-day processing.** Dates come from the run's
  interval or explicit override, not an uncontrolled current-date guess.
- [x] **Enable catchup and serial batch processing.** Missed dates can be
  processed in order when the local environment returns.
- [x] **Configure retries and timeouts.** Temporary failures can recover;
  unsuccessful work is not allowed to run indefinitely.
- [x] **Use a custom Docker image.** Pipeline dependencies are installed once
  during image construction instead of on every container start.
- [x] **Separate Python environments.** dbt/Snowflake packages live in
  `/opt/pipeline-venv`; Airflow and Cosmos use Airflow's own Python environment.
- [x] **Preserve logs and metadata.** Host-mounted logs and Docker volumes keep
  operational evidence beyond the life of an individual task process.
- [ ] **Run independently of the laptop.** No always-on hosted Airflow
  deployment has been implemented here.

## 18. Cosmos: seeing each dbt model in Airflow

Originally, `build_models` was one Bash task running a single dbt build command.
If a model failed, Airflow mainly showed that the whole build task had failed.

Cosmos now expands `build_models` into a task group. The dashboard can show a
model's run task, its tests, and dependent tasks separately. Independent work
can proceed in parallel within the configured four-task limit.

All 14 models are represented: four staging models, three intermediate models,
and seven mart-layer models. The customer snapshot is separate. The two
ephemeral models appear with no-op placeholders because dbt inserts their SQL
into other queries; their data tests still execute.

Tests involving multiple models are detached so they wait for their parents.
The 24 RAW-source tests remain a separate step because source rendering is
disabled in Cosmos and freshness is already handled explicitly.

### How Cosmos was integrated

1. Pin `astronomer-cosmos==1.16.0` in `airflow/requirements.txt`.
2. Install it into a Docker image that retains Airflow 3.2.2 and Python 3.12.
3. Keep dbt in its separate virtual environment.
4. Build a manifest using placeholder profile settings and `dbt parse`, without
   querying Snowflake or adding real credentials to the image.
5. Point the task group at that manifest, the mounted dbt project, and the
   credential-free profile template.
6. Execute dbt with LOCAL mode and a subprocess using
   `/opt/pipeline-venv/bin/dbt`.
7. Pass the batch's `customer_snapshot_date` to every relevant dbt task.
8. Preserve callbacks, count-check ordering, retries, and the existing snapshot.
9. Validate rendering, test coverage, serialization, and actual scheduled execution.

The image is tagged `chaos-airflow:3.2.2-python3.12-cosmos1.16.0`.

### Cosmos checklist explained

- [x] **Expose individual model progress.** Expand `build_models` in the graph
  for the new run instead of expecting one build rectangle.
- [x] **Keep model dependencies.** Cosmos uses dbt's project map to connect tasks.
- [x] **Preserve selected test coverage.** Checks verified a task exists to
  execute each test selected by the previous build command.
- [x] **Allow new tasks to start.** First-instance handling avoids the missing
  historical task problem previously found in the count tasks.
- [x] **Validate an actual full run.** The November 10 run for November 9 data
  completed all 64 tasks successfully.
- [x] **Keep worker-only Snowflake credentials.** DAG parsing does not need the
  root Snowflake environment file.
- [ ] **Automatically refresh an image manifest after arbitrary code edits.**
  After changing dbt SQL, YAML, macros, or packages, rebuild the image and
  recreate the services after active runs finish. Otherwise the graph can be
  older than the mounted project.

Cosmos adds visibility and more individual tasks; it does not itself make a
load idempotent, fix business rules, or keep a stopped computer running. More
tasks can also add startup and scheduling overhead compared with one dbt command.

## 19. Idempotency: safely doing the same work again

Idempotency means repeating an operation with unchanged input leaves the
intended business result unchanged. Pressing the same lift button twice should
not create a second lift journey; loading the same batch twice should not
double the reported sales.

Different layers achieve this differently:

| Layer | Rerun behavior |
|---|---|
| Generated files | Reuse stable inputs and overwrite that date's files |
| RAW ingestion | Delete and replace the requested entity/date batch |
| Staging | Select one record per business key using stable ordering |
| Customer snapshot | Retain existing history when the source version timestamp has not changed |
| Product/customer/date dimensions | Rebuild from current inputs using repeatable keys |
| Fact | MERGE matching item keys instead of blindly appending |
| Revenue summaries | Rebuild the grouped result from the current fact |

The exact `_loaded_at` value can change on reload. That is an operational load
timestamp, not evidence that a second business sale should be added.

### Two different checks exist

**Ingestion-only check:** `ingestion/load.py --check-idempotency DATE` compares
RAW totals around a reload. It performs real database writes and requires all
four local source files. It does not prove the customer snapshot and marts are
stable.

**Full-rerun count check:** `ingestion/check_idempotency.py` is called before
and after the DAG's processing when `check_idempotency=true`.

The full check captures:

- Total row counts in all four RAW tables.
- Selected-batch counts in those RAW tables.
- Total customer snapshot rows.
- Total customer and product dimension rows.
- Total order-item fact rows.
- Duplicate and null fact item-key counts.

It then fails if counts differ or fact keys are invalid. Baseline creation
requires an already loaded date with rows in all four RAW entities. The baseline
is saved under:

```text
airflow/logs/pipeline/<run_id>/idempotency_counts.json
```

After counts, differences, and PASS/FAILED are printed in `verify_counts` task
logs. Existing baselines are not silently overwritten. These generated files
are ignored by Git.

### Idempotency checklist explained

- [x] **Implement rerun-safe behavior at multiple layers.** A stable fact depends
  on more than just stable file generation.
- [x] **Provide a before/after count comparison.** The comparison is executable,
  not just a claim that MERGE should work.
- [x] **Make the full check opt-in.** Normal daily loads should add new data, so
  unchanged total counts would be the wrong expectation for every new day.
- [x] **Require unique, non-null fact keys.** Equal row totals alone can hide
  some duplicate-key problems.
- [ ] **Record a confirmed full count comparison as completed.** The recorded
  first Cosmos run used the normal scheduled settings with this check off.
  Count-task success in that run means the optional tasks completed their
  no-op path, not that the before/after comparison was performed.
- [ ] **Treat count stability as full content equality.** Equal counts do not
  prove every amount, address, or key mapping is identical. Stronger comparisons
  can also compare business values or hashes.

Use an unchanged latest processed batch and avoid concurrent external writers
when checking counts. The check detects changes after processing; it does not
undo committed loads or model updates. Do not replay old customer dates after
newer snapshot history just to test a rerun.

## 20. Notifications and logs

### Email behavior

`airflow/dags/pipeline_alerts.py` implements notifications using SMTP. The
configured provider is Brevo, with STARTTLS on port 587.

- A task failure email is attempted after its retries are exhausted.
- A single success email is attempted when the entire DAG completes.
- A task that fails once but succeeds on retry does not produce a final-failure
  email for that recovered attempt.
- Success notifications are for future completions; old successful runs are
  not emailed merely because the callback was added later.

Failure details include the DAG, task, batch date, run ID, error class, and a
log/dashboard link. Raw exception strings and environment variables are not
included because they can contain sensitive details.

The Brevo integration initially returned SMTP code 525. The account was blocking
unrecognized outgoing IPs while the local internet IP could change. The user
disabled the SMTP IP restriction, a test email was accepted, and the user
confirmed receiving it. The first complete Cosmos run also logged a successful
success-email send. SMTP acceptance/logging is not proof that every future
message reaches the inbox; spam filtering and delivery problems can still occur.

### Slack and availability

Slack failure delivery is implemented as an optional channel, but its webhook
is not configured and Slack remains disabled at the user's request.

Delivery is best-effort. A notification problem is logged without undoing a
successful warehouse run. There is no durable message queue that guarantees
resending failed notifications. A stopped laptop cannot send its own email
warning that it is stopped; that needs monitoring outside this local setup.

### Where to look for evidence

| Location | What it explains |
|---|---|
| `data/_chaos_log/DATE.json` | What defects the simulator injected for that day |
| Airflow run/task dashboard | Which run and step are queued, running, retrying, failed, or successful |
| `airflow/logs/` | Task execution and Airflow service logs |
| `airflow/logs/dag_processor/` | DAG parsing and callback messages, including notification outcomes |
| `airflow/logs/pipeline/<run_id>/` | Standalone dbt artifacts and optional count baselines |
| Individual Cosmos task logs | dbt model/test command output for that task |
| Snowflake query/load history | What statements and loads ran in the warehouse |
| `docs/journal.md` | Recorded project decisions, fixes, and validation results |

An ordinary "Filling up the DagBag" line means Airflow is reading the DAG
definition. It is not evidence that a warehouse model is currently running.

### Monitoring checklist explained

- [x] **Keep simulator and task logs.** Injection evidence and execution evidence
  answer different questions.
- [x] **Configure and test email delivery.** The SMTP test was received, and
  automatic callback sending has been recorded.
- [x] **Notify on success and final task failure.** The user can distinguish
  successful completion from work that exhausted its attempts.
- [x] **Keep notification secrets local.** SMTP keys and webhook values belong
  in ignored environment configuration.
- [ ] **Enable Slack.** Deferred; no configured webhook is assumed.
- [ ] **Add an external uptime monitor.** There is no independent system checking
  whether this laptop's Airflow is alive.

## 21. How the project was carried out

The project developed in stages rather than beginning with the final automated
pipeline already in place.

### A. Establish the source and architecture

The initial work defined the four entities, reporting questions, architecture,
and star-schema direction. Python then produced the initial 30-day dataset.
Repeatability and deliberate defects were important from the beginning.

A simulator issue initially made customer region changes hard to observe
because changes were spread over too long a timeline. The history anchor/window
made changes visible inside the generated test period.

### B. Prepare Snowflake and connect ingestion

The database, schemas, role, warehouse, file formats, and landing stage were
prepared. The ingestion code was connected to environment-based credentials,
dependencies were installed in the correct Python environment, and connection
and loader tests were checked.

The RAW design decision was made explicitly: preserve complete records in
VARIANT instead of automatically changing typed business columns in RAW.
The user initially loaded a single day before extending the loaded history.

### C. Build and validate staging

The four staging models were introduced with type conversion, normalized text,
deduplication, metadata, and tests. Missing environment variables and PowerShell
script-execution restrictions caused early command failures. Loading variables
into the correct process allowed dbt to start and connect correctly.

### D. Capture customer history before final reporting

Customer snapshot input, the snapshot, history intervals, and enrichment were
implemented. Historical source days were replayed chronologically rather than
assuming one snapshot of the latest state could recreate a month's changes.

A temporary Snowflake connection failure interrupted one attempt. Retrying after
connectivity recovered was different from fixing a SQL transformation defect.
The recorded manual progression later reached a complete `PASS=126` build at
that stage's model/test selection.

### E. Build dimensions, incremental facts, and summaries

The calendar, product/customer dimensions, incremental order-item fact,
point-in-time customer join, and two revenue summaries were added. Lookback and
correction handling were tested using local fixtures, and business reporting
rules were centralized so daily and regional totals could be reconciled.

Generic tests were expanded across all models and the snapshot, alongside the
ten custom SQL tests. Early documentation that said warehouse execution was
pending records what was true at that time; later live runs provide newer evidence.

### F. Add automation and notifications

Docker-based Airflow first coordinated generation, ingestion, freshness,
snapshots, and one dbt build task. The schedule was changed to 10:20 AM Lagos
time, catchup was enabled, and the DAG was unpaused for daily operation.

Email and optional Slack callbacks were added. Brevo replaced the earlier
Gmail sender plan. Failure delivery was configured first, then a whole-DAG
success email was added after successful runs correctly produced no failure email.

### G. Add count checks and fix their first-run dependency

Before/after count tasks were introduced as an optional rerun check. A later
scheduled run waited at `capture_counts`: the new tasks inherited a requirement
for previous task instances that did not exist.

Airflow's failed-dependencies command identified the cause. Removing the
previous-run dependency only from the optional count tasks unblocked the run
while retaining dependencies on the data-processing tasks. This was a scheduling
issue, not a slow Snowflake COUNT query.

### H. Integrate Cosmos and verify a live run

Cosmos was installed in the image, a credential-free manifest was built, and
the single transformation command became model/test tasks. Validation checked
the graph, date variables, coverage, callbacks, and Airflow serialization.

The integration preserved RAW-source tests separately and set explicit
first-instance handling on the new Cosmos tasks, including ephemeral placeholders.
The scheduled November 10 run processed November 9 data and succeeded on all
64 tasks. It ran from approximately 2:09 PM to 2:15 PM Lagos time, and the
success-email callback logged a send.

### What the recorded counts do and do not mean

| Recorded result | What it establishes |
|---|---|
| Earlier `PASS=46` and `PASS=126` dbt results | Those stages' selected work passed at that point in development |
| 50 offline checks during the recent change | The selected offline Airflow/ingestion checks passed; they are not a count of every test in the repository |
| 12 Docker DAG checks | Rendering, configuration, coverage, date logic, and serialization passed in the actual Airflow environment |
| 64 successful Airflow tasks | The first complete scheduled Cosmos workflow succeeded |
| 309 selected daily dbt tests | The recorded daily model/source test selection, not 309 separate Airflow tasks |
| Count tasks marked successful with the option off | The optional path was bypassed successfully, not a demonstrated full idempotency comparison |

## 22. Files, daily commands, and moving computers

### The repository map

| Path | What it is for |
|---|---|
| `Explanation.md` | This plain-language project walkthrough |
| `README.md` | Short project introduction and setup commands |
| `simulator/` | Repeatable source generation and chaos injection |
| `data/` | Generated daily files and chaos logs; ignored by Git |
| `ingestion/` | Snowflake connection, SQL builders, loading, and count checks |
| `dbt_project/` | Transformations, snapshots, macros, configurations, and tests |
| `airflow/` | Docker services, image definition, DAGs, validation scripts, and notification instructions |
| `dashboard/` | Local Streamlit reporting app, read-only Snowflake queries, metric helpers, tests, and setup instructions |
| `docs/` | Architecture diagrams, business questions, model notes, and journal |
| `OTHER/01_setup.sql` | Snowflake administrative setup reference |
| Root `requirements.txt` | Python dependencies for the simulator, ingestion, dbt, and local checks |
| `airflow/requirements.txt` | Cosmos dependency for the Airflow image |
| `.env.example` files | Shareable configuration templates containing no real credentials |
| Local `.env` files | Actual environment-specific values; not committed |
| `.dockerignore` | Keeps secrets, generated data, logs, and other excluded files out of the image build context |
| `.gitattributes` | Includes line-ending rules needed by Linux shell scripts in Docker |
| `.gitignore` rules | Prevent generated files, environments, and credentials from being committed |
| `LICENSE` | Repository license |

The local legacy `.gitignore/.env` location is supported as an ingestion fallback
only when root `.env` is absent. New clones should have a normal `.gitignore`
file and use root `.env` as the authoritative pipeline configuration.

Root `.env` supplies Snowflake settings. `airflow/.env` supplies Compose/Airflow
and notification settings. Only the worker receives the root Snowflake file;
Airflow components share the separate notification configuration.

### Common commands

Commands below are examples, not commands executed by reading this guide. Use
the intended date and distinguish read-only inspection from commands that write
files or warehouse data. Local Python commands assume the project's environment
is active and dependencies are installed.

**From the project root: generate source files.** This writes or replaces the
selected local date's files.

```powershell
python -m simulator.generate --date 2026-11-09
```

**From the project root: load a batch manually.** This writes to Snowflake RAW.

```powershell
python -m ingestion.load --date 2026-11-09
```

**From the project root: inspect loaded RAW counts.**

```powershell
python -m ingestion.load --verify
```

The loader's verification mode does not reload files, but its startup still
ensures the RAW table definitions exist before reporting.

**From the project root: load dbt settings and check the connection.**

```powershell
. .\dbt_project\load_env.ps1
dbt debug --project-dir dbt_project --profiles-dir dbt_project
```

**From the `airflow` folder: start services and inspect health.** Open Docker
Desktop first and wait for its Linux engine to be ready.

```powershell
docker compose up -d --no-build
docker compose ps
```

If the image does not exist yet, build it before starting the services. After
dbt project changes, also rebuild to refresh the Cosmos manifest:

```powershell
docker compose build
docker compose up -d --no-build
```

Wait for active runs to finish before recreating services. Do not use volume
deletion as a routine restart procedure; it would remove local Airflow metadata.

**From the `airflow` folder: inspect progress in the terminal.**

```powershell
docker compose exec airflow-scheduler airflow dags list-runs chaos_ecommerce_daily
docker compose exec airflow-scheduler airflow tasks states-for-dag-run chaos_ecommerce_daily "PASTE_RUN_ID_HERE"
```

`running` means executing, `up_for_retry` means waiting for another attempt,
`success` means completed, and `failed` means the task failed. An empty state
often means a task has not yet become eligible. Inspect dependencies rather
than assuming every waiting task is running a slow query.

**From PowerShell inside `airflow`: trigger an idempotency-check rerun.** Replace
the example date with the latest successfully processed, unchanged batch.
This starts real generation/loading/transformation work; it is not a dry run.

```powershell
docker --% compose exec -T airflow-scheduler airflow dags trigger chaos_ecommerce_daily --conf "{\"batch_date\":\"2026-11-09\",\"check_idempotency\":true}"
```

The `--%` form is for Windows PowerShell native-command quoting. Do not copy
that exact quoting into a Linux shell. The Airflow manual trigger form also
allows `batch_date` and the boolean `check_idempotency` to be supplied.

Open the dashboard at `http://localhost:8080`, choose the new run, expand
`build_models`, and inspect individual task logs. For the optional count result,
open `verify_counts`; the baseline file is stored under that run's pipeline log
directory.

### Continuing on another computer

GitHub carries the code, SQL, templates, tests, and documentation. It does not
automatically carry passwords, generated Parquet files, local virtual
environments, Docker images, PostgreSQL volumes, or Airflow run history.

To continue elsewhere:

1. Push the desired code changes from the first machine.
2. Clone or pull the repository on the other machine.
3. Create a new Python virtual environment and install root requirements for
   local commands.
4. Install/start Docker Desktop and build the project's Airflow image.
5. Create local environment files from the examples and supply the real values
   privately on that machine.
6. Use the existing Snowflake database/history when that is the intended
   destination. Local Airflow metadata is separate from remote customer history.
7. Recreate or regenerate needed local data with the same simulator settings.
8. Review catchup and the latest captured snapshot date before enabling a newly
   initialized local Airflow deployment. A new local scheduler's missing history
   is not evidence that remote snapshot history can safely be replayed backward.

### Collaboration checklist explained

- [x] **Track source code and documentation in Git.** Changes have a reviewable
  history rather than depending on one laptop's unsaved files.
- [x] **Push completed work to GitHub.** The recorded implementation through
  Cosmos was pushed, including commit `7f4e39f`.
- [x] **Keep secrets and generated artifacts out of Git.** A clean code clone
  still needs private local configuration.
- [x] **Document decisions and recovery steps.** The journal records why things
  changed, while this guide explains how the parts fit together.
- [ ] **Assume dependency declarations are an automated CI pipeline.** Having
  pytest/linting packages listed does not mean GitHub automatically runs them.
  No GitHub Actions CI workflow is present in the reviewed repository.

## 23. What remains open

The project has demonstrated a complete daily path from simulated data to
tested revenue marts with orchestration and notifications. Remaining items
should be judged separately rather than treating a green DAG as proof that
every future feature exists.

| Remaining item | Current position |
|---|---|
| Dedicated product-performance/ranking mart | Proposed in the business questions; no model exists yet |
| AOV and regional unique-customer output measures | Need explicit implementation where desired; not all proposed metrics are stored |
| Recorded full-rerun before/after count result | Tooling exists; the recorded normal Cosmos run left the option off |
| Snapshot-only tests in the normal daily test selection | Declared, but not all included by the daily model selection |
| Complete missing-file contract for normal ingestion | Missing files are reported; normal loading can skip them |
| Full business-quality contract | Existing flags/reporting rules do not automatically certify every bad-total, sign, deletion, or correction scenario |
| Broader deliberate chaos campaign | Configurable defects and one added-column drift demonstration exist; a complete stress-test matrix is not documented as finished |
| Source hard-delete propagation | Not automatic in the incremental fact |
| Arbitrary schema evolution through all downstream layers | RAW retains added fields, but model adoption remains explicit |
| Slack webhook | Deferred and disabled |
| Always-on hosting and external uptime monitoring | Not implemented; local execution depends on the laptop and Docker |
| Durable notification retry queue | Not implemented; notification delivery is best-effort |
| BI dashboard | A local Streamlit app is implemented; live Snowflake reads currently require resolution of the reported unavailable/disabled session status |
| Automated GitHub CI | Tests exist; no CI workflow is present in the reviewed files |

For implementation details, use the SQL/Python files. For operational commands,
use [airflow/README.md](airflow/README.md),
[airflow/ALERTS.md](airflow/ALERTS.md), and the dbt model runbooks. For the
chronological evidence and earlier decisions, use
[docs/journal.md](docs/journal.md).

### Dashboard addition: December 1, 2026

The reporting layer now has a local Streamlit dashboard at localhost:8501.
It reads the daily and regional marts and shows date/currency-filtered revenue,
eligible orders, units, calculated AOV, historical regional comparisons, quality
indicators and CSV exports. It does not start Airflow, replace dbt's eligibility
rules, or change warehouse tables. Its five-minute cache can be cleared with
Refresh Snowflake data. Unknown costs/margins remain unavailable and currencies
are never combined. Hosting inside Snowflake or on a public service is not set up.

The app and 18 offline checks are implemented; the first live connection checks
were rejected by Snowflake, and the user confirmed the account/trial is suspended
or expired. The local server passed its health check, but live data access still
needs confirmation after Snowflake access is restored. See
[dashboard/README.md](dashboard/README.md) for local startup and
`python -m dashboard.check_connection` for a read-only connection test.

### Working DuckDB migration: December 2, 2026

The free local path is now implemented and verified. DuckDB stores RAW JSON,
snapshots and marts in local_warehouse/ecommerce.duckdb. Existing Parquet history
was replayed chronologically through December 1 and the model/source and snapshot
tests passed. Shared dbt models support both engines through adapter-aware
extraction/types/calendar macros; the suspended Snowflake account is not needed.

Streamlit now reads completed local reporting snapshots, so it does not hold a
database lock while the pipeline writes. Live data and UI rendering were checked.
The local Airflow rerun confirmed unchanged before/after counts, with 10,344
fact items, 618 customer versions, and zero invalid fact keys. The earlier open
count-verification item is therefore completed for DuckDB; it does not establish
that the suspended Snowflake account was reverified.

Use chaos_ecommerce_local for local scheduling. It has one writer task to avoid
DuckDB process-lock conflicts, rather than Cosmos's parallel per-model tasks.
The original Snowflake Cosmos DAG is retained and paused. The local DAG is
enabled for 10:20 Lagos completed-day batches, beginning with December 2 data
on December 3. Setup/commands are in [local_pipeline/README.md](local_pipeline/README.md).
