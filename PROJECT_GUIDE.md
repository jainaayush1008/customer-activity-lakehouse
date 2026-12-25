# SMS Lakehouse — Beginner's Guide to the Whole Project

This guide explains the project from zero. You do not need to know Databricks or dbt first.
Read it top to bottom once, then use it as a reference.

**Contents**
1. [What does this project do?](#1-what-does-this-project-do)
2. [Key words explained simply](#2-key-words-explained-simply)
3. [What is dbt, and what is its role here?](#3-what-is-dbt-and-what-is-its-role-here)
4. [Architecture](#4-architecture)
5. [The data, step by step](#5-the-data-step-by-step)
6. [How the project is connected to Databricks](#6-how-the-project-is-connected-to-databricks)
7. [Every file and what it does](#7-every-file-and-what-it-does)
8. [Tools and technologies used](#8-tools-and-technologies-used)
9. [How to run it](#9-how-to-run-it)
10. [How to look at the results](#10-how-to-look-at-the-results)
11. [How this compares with real company projects](#11-how-this-compares-with-real-company-projects)
12. [Effort: what it takes to build and run](#12-effort-what-it-takes-to-build-and-run)
13. [Problems we hit while setting it up](#13-problems-we-hit-while-setting-it-up)
14. [Learning exercises](#14-learning-exercises)
15. [Limits and caveats](#15-limits-and-caveats)

---

## 1. What does this project do?

### The business story
Imagine a company like Twilio. It runs an **SMS platform**. Other companies (its **customers**, called
*accounts*) use it to send text messages, such as one-time passcodes, delivery alerts or promotions.
The messages travel through phone **carriers** (Verizon, Jio, Vodafone and so on), and each carrier reports
back what happened: *queued, sent, delivered, undelivered, failed*.

The platform produces a huge amount of raw, messy data. Managers and customers want answers such as:

- Which carrier has the worst delivery rate?
- Why do messages fail? Which error codes are most common?
- How much did each customer send and get billed each day?
- Which campaigns perform best?

### What this project does
It builds a small **data platform** that turns the raw messy data into clean tables that answer those
questions. In short:

```
raw messy files  ──▶  cleaned data  ──▶  business tables you can query and chart
```

All data here is **fake (dummy) data** produced by a Python script. Nothing is real and nothing comes from
any company system. The goal is to *learn* how real data platforms are built.

### The pattern it teaches: the "medallion" architecture
Data goes through three quality levels, named after medals:

| Layer | Name | Meaning | Analogy |
|---|---|---|---|
| 🥉 | **Bronze** | Raw data exactly as it arrived, nothing fixed | Vegetables straight from the farm, with dirt |
| 🥈 | **Silver** | Cleaned, typed, de-duplicated, sensitive data masked | Washed and chopped vegetables |
| 🥇 | **Gold** | Business-ready tables built for reports and dashboards | The finished dish on the plate |

---

## 2. Key words explained simply

### Databricks words
| Word | Plain meaning |
|---|---|
| **Databricks** | A cloud platform for storing, processing and analysing large amounts of data. You use it through a website, a CLI and SQL. |
| **Workspace** | Your own Databricks "account area" with its own URL. Yours is `dbc-cd39de9e-eea4.cloud.databricks.com`. |
| **Lakehouse** | A design that combines a *data lake* (cheap file storage) with a *data warehouse* (fast SQL tables) in one place. |
| **Unity Catalog** | Databricks' system for organising and securing all data. Data is addressed in three levels, `catalog.schema.table`. |
| **Catalog** | Top-level folder. Here we use the catalog called `workspace`. |
| **Schema** | A folder inside a catalog. We use three: `bronze`, `silver`, `gold`. |
| **Table** | Rows and columns you can query with SQL. Example: `workspace.gold.dim_accounts`. |
| **View** | A saved query that looks like a table but stores no data of its own. |
| **Volume** | A Unity Catalog folder for *files* (CSV, JSON). We use one called `landing` as the raw-file drop zone. |
| **Delta** | Databricks' table format. It adds reliability on top of plain files, such as safe updates and history. |
| **Notebook** | A file of code (here Python) that Databricks runs. Files `00`, `01` and `02` are notebooks. |
| **Job** | A scheduled or on-demand workflow made of ordered **tasks**. Our job is `sms_daily_pipeline`. |
| **Serverless compute** | Databricks runs your code on machines it manages, so you don't create or size clusters. Free Edition only offers this. |
| **SQL Warehouse** | Compute that runs SQL. dbt sends its SQL to it. Yours is "Serverless Starter Warehouse". |
| **Auto Loader** | A Databricks feature that loads *only new files* from a folder into a table, and remembers what it already loaded. |
| **Databricks CLI** | A command-line tool (`databricks ...`) to talk to your workspace from your laptop. |
| **Asset Bundle (DAB)** | A way to describe jobs and code in YAML files and deploy them with one command. This is `databricks.yml`. |

### Data-engineering words
| Word | Plain meaning |
|---|---|
| **Pipeline** | A chain of steps that moves and transforms data automatically. |
| **ETL / ELT** | Extract, Transform, Load. ELT loads raw data first and transforms it *inside* the platform, which is what we do. |
| **Ingestion** | Bringing raw data into the platform. |
| **De-duplication** | Removing repeated copies of the same record. |
| **Masking / hashing PII** | Hiding personal data (phone numbers) so people can't read it. |
| **Fact table** | A table of events or transactions (one row per message). |
| **Dimension table** | A table describing things (one row per account or campaign). |
| **Mart** | A table built for one business question (for example, carrier performance). |
| **Grain** | What one row means, such as "one row per message". Always decide this first. |
| **Incremental** | Processing only new or changed data instead of everything every time. |
| **SCD2 (Slowly Changing Dimension, type 2)** | Keeping *history* of changes. If an account upgrades from "starter" to "growth", you keep both rows with dates. |
| **Idempotent** | Safe to run twice. The second run doesn't break or duplicate anything. |

---

## 3. What is dbt, and what is its role here?

### The one-sentence version
**dbt (data build tool) turns SELECT statements into tables and views in your warehouse, in the right order, and tests them.**

### The problem dbt solves
Imagine you have 12 SQL transformations. Some depend on others: table B is built from table A, and table C
from B. Without a tool you would:
- run them by hand in the correct order,
- copy-paste the same logic into many places,
- have no automatic way to check that results are right,
- have no documentation of where anything comes from.

### What dbt gives you
| dbt idea | What it means | Example in this project |
|---|---|---|
| **Model** | A `.sql` file containing one `SELECT`. dbt wraps it in `CREATE TABLE/VIEW`. | `fct_sms_messages.sql` |
| **`ref()`** | Refers to another model. dbt uses these to work out the **build order** and draw the **lineage graph**. | `{{ ref('stg_sms__messages') }}` |
| **`source()`** | Refers to a raw table that dbt did *not* create. | `{{ source('sms', 'raw_sms_messages') }}` |
| **Materialization** | How a model is stored: `view`, `table` or `incremental`. | staging = view, marts = table, fact = incremental |
| **Seed** | A small CSV in the repo that dbt loads as a table. | `country_pricing.csv` |
| **Snapshot** | Records history of changing rows (SCD2). | `snap_accounts` |
| **Test** | A check that must pass: not null, unique, accepted values, or custom SQL. | 50 data tests |
| **Unit test** | Checks your logic on tiny fake inputs, with no real data needed. | `test_stg_messages_dedup_encoding_and_masking` |
| **Macro** | Reusable SQL written with Jinja templating, like a function. | `mask_phone()`, `sms_segments()` |
| **Docs / lineage** | Auto-generated documentation and dependency graph. | `make dbt-docs` |

### dbt's exact role in *this* project
dbt does **everything from bronze to gold**: the **T** (transform) in ELT.

```
BRONZE (raw tables)  ──── dbt ────▶  SILVER (clean)  ──── dbt ────▶  GOLD (marts)
 loaded by Auto Loader               built by dbt                      built by dbt
```

Concretely, dbt here:
1. **Cleans** raw data: casts text to proper types, removes duplicates, hashes and masks phone numbers.
2. **Joins** messages with their delivery events.
3. **Builds** the dimensions, the fact table and the marts.
4. **Tracks history** of account changes (snapshot).
5. **Tests** the data (67 steps in the last run: models, seeds, snapshot, tests, unit test).
6. **Documents** the lineage.

### What dbt does *not* do
dbt does **not** move or ingest files and does **not** schedule itself. It only runs SQL *inside* Databricks.
That is why we have Python notebooks (generate and ingest) and a Databricks Job (schedule and order).

### Where the compute happens
dbt itself is just a small program. When it runs, it sends SQL to your **SQL Warehouse**, and the
*warehouse* does the heavy work inside Databricks. dbt is the "chef giving orders" and the warehouse is the "kitchen".

---

## 4. Architecture

### The big picture
```
                              YOUR LAPTOP
                    ┌──────────────────────────────┐
                    │  this repo (code + configs)  │
                    │  databricks CLI              │
                    └──────────────┬───────────────┘
                                   │  databricks bundle deploy / run
                                   ▼
┌───────────────────────────── DATABRICKS WORKSPACE ─────────────────────────────┐
│                                                                                │
│   JOB:  sms_daily_pipeline   (runs the 4 tasks in order)                       │
│                                                                                │
│  ┌──────────────┐  ┌──────────────────┐  ┌─────────────────┐  ┌────────────┐   │
│  │ 1. setup     │─▶│ 2. generate data │─▶│ 3. ingest       │─▶│ 4. dbt     │   │
│  │ schemas +    │  │ Python writes    │  │ Auto Loader     │  │ build      │   │
│  │ Volume       │  │ fake files       │  │ files → tables  │  │ silver+gold│   │
│  └──────────────┘  └────────┬─────────┘  └────────┬────────┘  └─────┬──────┘   │
│   notebook 00              │ notebook 01          │ notebook 02     │ dbt task  │
│                            ▼                      ▼                 ▼           │
│        ┌───────────────────────────────────────────────────────────────────┐   │
│        │  UNITY CATALOG  →  catalog: workspace                             │   │
│        │                                                                   │   │
│        │  bronze.landing (Volume: raw files)                               │   │
│        │  bronze.raw_sms_*      (4 raw tables, all strings)                │   │
│        │  silver.stg_*, int_*, seeds, snap_accounts                        │   │
│        │  gold.fct_*, dim_*, mart_*                                        │   │
│        └───────────────────────────────────────────────────────────────────┘   │
│                                                                                │
│   SQL WAREHOUSE (serverless) ◀── dbt sends SQL here                            │
│   SQL EDITOR / dashboards  ◀── you query the gold tables                       │
└────────────────────────────────────────────────────────────────────────────────┘
```

### The four tasks of the job

| # | Task | What runs | Reads | Writes |
|---|---|---|---|---|
| 1 | `setup_catalog` | notebook `00` | nothing | schemas `bronze`/`silver`/`gold` + Volume `landing` |
| 2 | `generate_landing_data` | notebook `01` + Python generator | nothing | CSV/JSONL files in the Volume |
| 3 | `ingest_bronze` | notebook `02` (Auto Loader) | files in the Volume | 4 `raw_sms_*` tables in `bronze` |
| 4 | `dbt_build` | dbt (`dbt deps`, `dbt build`) | bronze tables | silver and gold objects |

Each task starts only after the previous one succeeds. If one fails, the rest are **skipped**. That is what
happened in our first run: the dbt unit test failed and the dependent models were skipped.

### Environments
`databricks.yml` defines two **targets**:
- `dev` (default): for learning and testing. The job name gets a `[dev <you>]` prefix and the schedule is paused.
- `prod`: for the "real" environment, with a different catalog (`sms_prod`) and an unpaused schedule.

On Free Edition you only use `dev`, with `catalog=workspace`.

---

## 5. The data, step by step

### 5.1 The raw data (what the generator creates)
| Entity | File type | Content | Deliberate "mess" you must handle |
|---|---|---|---|
| `accounts` | CSV | Customers; a full snapshot each day | Plan upgrades and suspensions change over time, so we need history |
| `campaigns` | CSV | Messaging campaigns; daily snapshot | — |
| `sms_messages` | JSONL | One row per message sent | ~0.2% duplicates, 5% with no campaign, non-English text, phone numbers (PII) |
| `delivery_events` | JSONL | Lifecycle events per message | ~0.5% duplicate events, one "bad" carrier per country |

The generator (`src/data_generator/generate_sms_data.py`) uses only Python's standard library and is
**deterministic**: the same dates produce the same output, which makes it reproducible and testable.

Files are written like this: `/Volumes/workspace/bronze/landing/<entity>/dt=YYYY-MM-DD/<file>`.

### 5.2 Bronze: raw tables (notebook 02, Auto Loader)
- Auto Loader reads **only new files** and records progress in a **checkpoint**, so rerunning doesn't duplicate data.
- **Every column is stored as text (STRING).** Bronze should never fail because of a bad value. Typing happens later.
- Two audit columns are added: `_source_file` (where the row came from) and `_ingested_at` (when).
- Unexpected new columns go to `_rescued_data` instead of crashing the load.
- Result: `raw_sms_accounts`, `raw_sms_campaigns`, `raw_sms_messages`, `raw_sms_delivery_events`.

### 5.3 Silver: cleaned data (dbt)
| Object | Type | What it does |
|---|---|---|
| `stg_sms__accounts` | view | Keeps the latest snapshot row per account, lower- or upper-cases values, casts dates |
| `stg_sms__campaigns` | view | Same idea for campaigns |
| `stg_sms__messages` | view | **De-duplicates** by `message_id` (keeps the latest ingested copy), **hashes** the phone with SHA-256, **masks** it (`********0123`), works out **encoding** (GSM-7 or UCS-2) and **segments**, casts types |
| `stg_sms__delivery_events` | view | De-duplicates by `event_id`, casts timestamps |
| `int_sms__message_delivery` | view | Collapses many events into **one row per message** with a final status. Precedence: delivered > undelivered > failed > sent > queued, so late events can't move a message backwards |
| `country_pricing`, `sms_error_codes` | seeds | Small lookup tables loaded from CSV |
| `snap_accounts` | snapshot | **SCD2 history** of account plan, status and name |

**Why SMS segments matter:** an SMS has a size limit. Plain-text (GSM-7) messages fit 160 characters in one
segment. Messages with non-English characters (UCS-2) fit only 70. Longer messages are split into several
segments, and customers are billed per segment. The same rule is coded in both the Python generator and the dbt macro.

### 5.4 Gold: business-ready tables (dbt)
| Table | Grain (one row =) | Answers |
|---|---|---|
| `fct_sms_messages` | one message | Everything about each message: status, latency, billed amount. **Incremental** |
| `dim_accounts` | one account (current) | Who the customer is now |
| `dim_campaigns` | one campaign | Campaign details |
| `fct_daily_account_summary` | account × day | Usage and billing per customer per day |
| `mart_carrier_performance` | country × carrier | Delivery, failure rate and latency per carrier |
| `mart_campaign_performance` | one campaign | How each campaign performed |
| `mart_failure_analysis` | day × error code × carrier | Why messages fail |

### 5.5 The incremental fact table (the most important dbt idea here)
`fct_sms_messages` does not rebuild everything each run. It uses `incremental_strategy='merge'`:
- On the first run it builds everything.
- On later runs it re-processes only the **last 3 days** (`incremental_lookback_days`).
- **Why 3 days?** Delivery events arrive *after* the message is created, so recent messages must be re-checked.
- `MERGE` updates rows that already exist (matched on `message_id`) and inserts new ones.

---

## 6. How the project is connected to Databricks

There are **three connections**. Understanding them explains everything.

### Connection 1: Your laptop → Databricks (the CLI)
- `databricks auth login` stores a login for your workspace on your machine.
- `databricks bundle deploy` **uploads** the code (notebooks, generator, dbt project) to your workspace
  under `/Workspace/Users/<you>/.bundle/sms_lakehouse/dev/files` and **creates the job** from the YAML.
- `databricks bundle run ...` **starts** the job.

### Connection 2: The job → notebooks (Python / Spark)
- Notebook tasks run on **serverless compute** and use Spark and Unity Catalog directly (`spark.sql`, `spark.readStream`).
- They create schemas, write files to the Volume and load bronze tables.

### Connection 3: dbt → SQL Warehouse
- The job's `dbt_task` runs dbt commands in a serverless **environment** (`dbt_env`) that installs `dbt-databricks`.
- dbt sends its SQL to the **SQL Warehouse** whose ID is passed in (`warehouse_id`).
- Databricks generates dbt's connection profile automatically for this task, so **no passwords live in the repo**.
- For *local* dbt runs, `dbt_project/profiles.yml` reads three environment variables:
  `DATABRICKS_HOST`, `DATABRICKS_HTTP_PATH` and `DATABRICKS_TOKEN`.

### The files that define the connection
| File | What it controls |
|---|---|
| `databricks.yml` | Bundle name, variables (`catalog`, `warehouse_id`), `dev`/`prod` targets, files to skip |
| `resources/sms_pipeline_job.yml` | The job: parameters, the 4 tasks and their order, the dbt environment |
| `dbt_project/dbt_project.yml` | dbt settings: which schema/materialization each folder uses |
| `dbt_project/macros/generate_schema_name.sql` | Makes dbt use `silver`/`gold` exactly, not `schema_silver` |
| `dbt_project/profiles.yml` | How *local* dbt connects (env vars) |

### Isolation between environments
Environments are separated by **catalog** (`sms_dev` and `sms_prod` in the original design, `workspace` for you).
Schema names are the same in each catalog, so the same code runs in either one.

---

## 7. Every file and what it does

```
sms-lakehouse/
├── README.md                      Short original overview
├── PROJECT_GUIDE.md               This file
├── Makefile                       Shortcuts: make test, make generate, make deploy ...
├── requirements.txt               Python packages: dbt-core, dbt-databricks, pytest
├── databricks.yml                 Asset Bundle: variables + dev/prod targets
├── resources/
│   └── sms_pipeline_job.yml       The Databricks Job (4 tasks + dbt environment)
├── src/
│   ├── data_generator/
│   │   └── generate_sms_data.py   Creates the fake data (stdlib only, deterministic)
│   └── notebooks/
│       ├── 00_setup_catalog.py    Creates schemas + Volume (idempotent)
│       ├── 01_generate_landing_data.py   Calls the generator, writes to the Volume
│       └── 02_ingest_bronze_autoloader.py  Auto Loader: files → bronze tables
├── dbt_project/
│   ├── dbt_project.yml            dbt configuration
│   ├── packages.yml               Needs dbt_utils (extra tests/macros)
│   ├── profiles.yml               Local connection settings (env vars only)
│   ├── models/
│   │   ├── staging/               stg_* views + sources + staging tests + unit test
│   │   ├── intermediate/          int_sms__message_delivery
│   │   └── marts/                 dims, fact, marts + tests + exposure
│   ├── seeds/                     country_pricing.csv, sms_error_codes.csv
│   ├── snapshots/snap_accounts.yml   SCD2 history of accounts
│   ├── macros/                    mask_phone, sms_encoding, sms_segments, schema naming
│   ├── tests/                     Custom SQL tests
│   └── analyses/worst_carriers.sql   An example analysis query (not built into a table)
├── tests/test_generator.py        pytest tests for the Python generator
└── .github/workflows/ci.yml       Automatic checks on every pull request
```

### The tests in this project
| Kind | Where | Checks |
|---|---|---|
| Python unit tests | `tests/test_generator.py` | The generator is deterministic and produces the expected shape |
| dbt generic tests | `_staging.yml`, `_marts.yml` | `not_null`, `unique`, `accepted_values`, `relationships`, ranges |
| dbt singular tests | `dbt_project/tests/` | Custom rules, for example "delivered time can't be before sent time" |
| dbt unit test | `_staging.yml` | The dedupe, encoding, segments and masking logic on tiny fake rows |
| Severity | `assert_segments_match_platform_report` | Configured as `warn` (reports but doesn't stop the build) |

---

## 8. Tools and technologies used

| Tool | Role in this project |
|---|---|
| **Databricks (Free Edition)** | The platform where everything runs |
| **Unity Catalog** | Organises and governs catalogs, schemas, tables and Volumes |
| **Delta Lake** | Table format for all tables |
| **Serverless compute** | Runs the notebooks and dbt, with no clusters to manage |
| **SQL Warehouse** | Runs dbt's SQL |
| **Auto Loader (Spark Structured Streaming)** | Incremental file ingestion into bronze |
| **PySpark / Python** | Notebooks and the data generator |
| **dbt-core + dbt-databricks** | All silver and gold transformations, tests and docs |
| **dbt_utils** | Extra generic tests (ranges, unique combinations) |
| **Databricks CLI + Asset Bundles** | Deploy and run from the command line |
| **Make** | Short commands for common tasks |
| **pytest** | Tests for the Python generator |
| **GitHub Actions (CI)** | Automatic checks on pull requests (optional; needs a GitHub repo) |
| **SQL (Spark SQL) + Jinja** | The language of dbt models |
| **YAML** | Configuration for dbt, bundles and jobs |

---

## 9. How to run it

### One-time setup
```bash
# 1. Install the Databricks CLI
brew trust databricks/tap && brew install databricks

# 2. Log in to your workspace
databricks auth login --host https://dbc-cd39de9e-eea4.cloud.databricks.com

# 3. Python environment for local checks
cd /Users/aayush/sms-lakehouse
make install && source .venv/bin/activate
make test            # Python generator tests (no Databricks needed)
```

### Deploy and run the pipeline
```bash
export WAREHOUSE_ID=0b756a128e49c090      # from: databricks warehouses list

databricks bundle validate -t dev --var="warehouse_id=$WAREHOUSE_ID" --var="catalog=workspace"
databricks bundle deploy   -t dev --var="warehouse_id=$WAREHOUSE_ID" --var="catalog=workspace"
databricks bundle run sms_daily_pipeline -t dev \
  --var="warehouse_id=$WAREHOUSE_ID" --var="catalog=workspace" \
  --params catalog=workspace,days=1,messages_per_day=1000
```
- `validate` checks the YAML without changing anything.
- `deploy` uploads the files and creates or updates the job.
- `run` starts the job and waits for the result.
- Always include `--var` flags on **both** `deploy` and `run`.

### More data
Change the parameters: `days=7` generates seven days. `messages_per_day=1000` keeps it small for Free Edition quotas.
Running again with new dates adds data. Auto Loader reads only the new files and the fact table merges only the recent days.

### Running dbt on its own (optional)
```bash
export DATABRICKS_HOST=dbc-cd39de9e-eea4.cloud.databricks.com
export DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/0b756a128e49c090
export DATABRICKS_TOKEN=<personal access token>     # keep this secret; never commit it
export DBT_CATALOG=workspace
make dbt-build
```
Create the token in Databricks under **Settings → Developer → Access tokens**. The bronze tables must exist first.

---

## 10. How to look at the results

**In the Databricks UI**
- **Jobs & Pipelines**: see the run and each task's status and logs. Green means success.
- **Catalog → workspace**: browse `bronze`, `silver` and `gold` and every table's columns, sample data and lineage.
- **SQL Editor**: run queries.

**Useful queries**
```sql
-- Which carriers deliver worst?
select * from workspace.gold.mart_carrier_performance order by delivery_rate;

-- Why do messages fail?
select * from workspace.gold.mart_failure_analysis order by 1 desc limit 20;

-- Daily usage and billing per customer
select * from workspace.gold.fct_daily_account_summary order by activity_date desc limit 20;

-- Raw vs clean: see what the cleaning did
select count(*) from workspace.bronze.raw_sms_messages;
select count(*) from workspace.silver.stg_sms__messages;   -- slightly fewer: duplicates removed
```

---

## 11. How this compares with real company projects

| Real-world practice | In this project |
|---|---|
| Code lives in Git, with pull requests and reviews | Structure is ready; not pushed to GitHub yet |
| Medallion layers | Yes: bronze, silver, gold |
| Declarative deployment (Asset Bundles or Terraform) | Yes: `databricks.yml` |
| Separate dev and prod environments | Yes: two targets and two catalogs (you use only dev) |
| CI runs tests on every pull request | Yes: `.github/workflows/ci.yml` |
| CD deploys on merge, as a service principal | Not included |
| Real data source (Kafka, databases, APIs) | Replaced by a dummy data generator |
| Data tests and contracts | Yes: tests; contracts are suggested as an extension |
| Monitoring, alerts, dashboards | Alert placeholder only; a dashboard is suggested next |

---

## 12. Effort: what it takes to build and run

These are **rough estimates**, not measured numbers.

### Building something like this from scratch
| Part | Rough effort for someone fairly new |
|---|---|
| Understanding Databricks and Unity Catalog basics | 1–2 days |
| Learning dbt basics (models, ref, tests, seeds, snapshots) | 2–3 days |
| Data generator | 1–2 days |
| Auto Loader ingestion notebooks | 1 day |
| dbt models, tests, macros, snapshot | 3–5 days |
| Job + Asset Bundle + CI | 1–2 days |
| Debugging against a real workspace | 1–3 days |
| **Total** | **roughly 2–3 weeks part-time** |

### Running it today
| Action | Typical effort |
|---|---|
| First deploy and run, including setup | 1–3 hours (most of it was login and fixing config) |
| A normal daily run afterwards | ~5–10 minutes, mostly waiting for compute |
| Cost | Free Edition costs nothing, but has daily compute quotas |

### Ongoing effort in a real company
- Someone owns the pipeline: they watch failures, fix data issues and review changes.
- Schema changes from the source system are the most common cause of breakage.
- Tests and alerts exist to cut that work down.

---

## 13. Problems we hit while setting it up

These are real issues from this session, and they are typical of real projects.

| Problem | Cause | Fix |
|---|---|---|
| `Refusing to load formula from untrusted tap` | Homebrew didn't trust the Databricks tap | `brew trust databricks/tap` |
| `parse error near '\n'` | Typed `<id from step 3>` literally; `<` `>` are shell symbols | Use the real ID, no angle brackets |
| `Task "dbt_build" requires a cluster or an environment` | Serverless dbt tasks need an environment | Added `environments:` + `environment_key: dbt_env` in `resources/sms_pipeline_job.yml` |
| `no value assigned to required variable warehouse_id` | `--var` flags missing on `bundle run` | Add the `--var` flags to every `bundle` command |
| Catalog `sms_dev` can't be created on Free Edition | Free Edition may not allow new catalogs | Use `catalog=workspace` |
| dbt **unit test failed** (33 steps skipped) | Test expected 9 `*` for a 12-character phone; the code correctly gives 8 | Fixed the expected values in `_staging.yml` |

**Lesson:** when one dbt step fails, everything that depends on it is **skipped**. Always find the *first* failure.

---

## 14. Learning exercises

1. **Auto Loader**: run the job twice. Does the second run re-load old files? (It shouldn't.)
2. **Dedup**: compare `count(*)` of `bronze.raw_sms_messages` and `silver.stg_sms__messages`.
3. **Masking**: read `mask_phone` in `macros/sms_helpers.sql`. Query `recipient_masked` and `recipient_hash`.
4. **Incremental**: run for a later `start_date`. Read `fct_sms_messages.sql` and explain the lookback window.
5. **SCD2**: run day by day (`start_date=2026-02-01,days=1`, then `2026-02-02`, …). Find an account with two rows in `silver.snap_accounts`.
6. **Break a test on purpose**: edit an `accepted_values` list, run, and watch downstream models skip. Then fix it.
7. **Lineage**: run `make dbt-docs` and study the graph.
8. **Analytics**: which carrier is worst? Which error category dominates?
9. **Dashboard**: build an AI/BI dashboard on the gold tables (the `exposure` in `_marts.yml` is waiting for it).
10. **Git**: put the project in a GitHub repo and open a pull request to see CI run.

---

## 15. Limits and caveats

- The data is fake and the generator is simplified. Real GSM-7 has an extended character set; here any non-ASCII text counts as UCS-2.
- **Free Edition** has quotas, one small SQL warehouse, restricted outbound internet and possibly no catalog creation, which is why we use `workspace`.
- The `prod` target, schedule and CI are designed for a paid workspace; you do not need them to learn.
- dbt printed deprecation warnings about `freshness` placement in `_sms__sources.yml`. They are harmless for now.
- Never commit personal access tokens or `.env` files. `.gitignore` already excludes `.env`.
