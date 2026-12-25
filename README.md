# SMS Lakehouse — Databricks + dbt end-to-end learning project

A realistic mini data platform for an **SMS / CPaaS provider** (think Twilio-style): customers (accounts) run
campaigns, send messages, and carriers report delivery events. Everything is dummy, deterministic data.

## Architecture

```
 generator (Python)          Auto Loader                    dbt (on SQL warehouse)
┌────────────────────┐   ┌──────────────────┐   ┌──────────────────────────────────────────────┐
│ UC Volume landing  │──▶│ BRONZE (raw,     │──▶│ SILVER: staging views, int_ models, seeds,   │──▶ GOLD marts
│ /Volumes/<cat>/    │   │ all STRING +     │   │         snapshot (SCD2)                      │    (tables)
│  bronze/landing/   │   │ audit columns)   │   │ dedupe · cast · mask PII · test              │
└────────────────────┘   └──────────────────┘   └──────────────────────────────────────────────┘
        ▲                                                       orchestrated by one Databricks Job
        └── all deployed with a Databricks Asset Bundle (databricks.yml) — dev / prod targets
```

| Layer | Schema | Objects |
|---|---|---|
| Landing | `bronze.landing` (Volume) | `accounts/`, `campaigns/`, `sms_messages/`, `delivery_events/` → `dt=YYYY-MM-DD/` files |
| Bronze | `bronze` | `raw_sms_accounts`, `raw_sms_campaigns`, `raw_sms_messages`, `raw_sms_delivery_events` |
| Silver | `silver` | `stg_sms__*` (views), `int_sms__message_delivery` (view), seeds `country_pricing`, `sms_error_codes`, snapshot `snap_accounts` |
| Gold | `gold` | `fct_sms_messages` (incremental merge), `dim_accounts`, `dim_campaigns`, `fct_daily_account_summary`, `mart_campaign_performance`, `mart_carrier_performance`, `mart_failure_analysis` |

Environments are isolated by **catalog** (`sms_dev`, `sms_prod`); schema names are identical in each
(see `macros/generate_schema_name.sql`).

### The dummy data (and the problems deliberately baked in)
| Entity | Format | Realism you will have to handle |
|---|---|---|
| accounts | CSV, daily full snapshot | plan upgrades & suspensions drift over time → **SCD2** |
| campaigns | CSV, daily full snapshot | — |
| sms_messages | JSONL | ~0.2 % duplicate deliveries · 5 % have no campaign · non-ASCII bodies (UCS-2, more segments) · PII phone numbers |
| delivery_events | JSONL | lifecycle queued→sent→delivered/undelivered/failed · ~0.5 % duplicate events · one "bad" carrier per country |

## Repo layout
```
databricks.yml                 bundle: variables, dev/prod targets
resources/sms_pipeline_job.yml Job: setup → generate → bronze → dbt build
src/data_generator/            stdlib-only generator (CLI + importable)
src/notebooks/                 00 setup · 01 generate · 02 Auto Loader ingest
dbt_project/                   models/{staging,intermediate,marts}, seeds, snapshots, macros, tests, analyses
tests/                         pytest for the generator
.github/workflows/ci.yml       pytest + dbt parse + bundle validate
```

## Quick start

**0. Prereqs:** a Unity Catalog workspace, a SQL warehouse (serverless is fine), [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) v0.250+,
permission to create a catalog (or ask admin for `sms_dev` and `sms_prod` and grant yourself `ALL PRIVILEGES`).

```bash
make install && source .venv/bin/activate
make test                                   # generator unit tests – no Databricks needed
make generate                               # look at the raw files locally in ./data/landing

databricks auth login --host https://<workspace>.cloud.databricks.com
export WAREHOUSE_ID=<sql-warehouse-id>
make bundle-validate
make deploy
make backfill                               # 30 days of history through the whole pipeline
make run                                    # a normal daily increment (today's files)
```
Then open the Job run, and in SQL editor try `select * from sms_dev.gold.mart_carrier_performance order by delivery_rate`.

**Run dbt on its own (local, against the warehouse):**
```bash
export DATABRICKS_HOST=<host-no-https> DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/<id> DATABRICKS_TOKEN=<pat>
make dbt-build          # deps + seed + snapshot + run + test
make dbt-docs           # lineage graph in the browser
cd dbt_project && dbt build --select +fct_sms_messages --profiles-dir .   # one model + parents
```

## Learning path (do these in order)
1. **Auto Loader** – run `make run` twice. Second run ingests 0 new rows for old days: check `_checkpoints`. Add a new column to the generator → see `_rescued_data` / schema evolution.
2. **Staging** – read `stg_sms__messages`: why `row_number()` dedup, why hash+mask phone. Run the **unit test**: `dbt test --select test_type:unit`.
3. **Incremental merge** – `make run` on successive days; read `fct_sms_messages` and explain the lookback window. Then `dbt run --full-refresh -s fct_sms_messages`.
4. **Snapshots (SCD2)** – run the pipeline day by day (`start_date=2026-02-01,days=1`, then `2026-02-02` …). Query `silver.snap_accounts` where an account has two rows (a plan upgrade).
5. **Tests** – break something on purpose (change a value in `accepted_values`), watch `dbt build` fail and downstream models skip. Compare `warn` vs `error` severity (`assert_segments_match_platform_report`).
6. **Analytics** – which carrier has the worst delivery rate? Which error category dominates? (`mart_failure_analysis`). Answer: look at `mart_carrier_performance`.
7. **Productionise** – `databricks bundle deploy -t prod`, unpause the schedule, add `email_notifications`, add a Databricks AI/BI dashboard on the gold tables (`exposures` in `_marts.yml` is waiting for it).

## Where an org typically goes next (extension ideas)
* Swap the dummy generator for the real source (Kafka → Auto Loader / DLT, or Fivetran/Federation).
* `contract: {enforced: true}` on gold models; `access: public/private` + model versions.
* Slim CI: `dbt build --select state:modified+ --defer --state <prod manifest>` (hint in ci.yml).
* Source freshness: `dbt source freshness` (thresholds in `_sms__sources.yml`).
* Grants & row/column masks via Unity Catalog; service principal as `run_as` in prod.
* Liquid clustering instead of `partition_by` for the fact table.

## Honest caveats
* The Python generator, tests and `dbt parse` were validated locally. The Databricks-side pieces (bundle deploy, Auto Loader, `dbt build` against a warehouse) need a real workspace and could not be executed here – expect to tweak e.g. catalog-creation permissions or the `warehouse_id`.
* Encoding/segment logic is simplified (non-ASCII ⇒ UCS-2; real GSM-7 has an extended charset). The same rule lives in both `generate_sms_data.py` and `macros/sms_helpers.sql`.
* Requires dbt-core ≥ 1.10 (YAML snapshots, `arguments:` on generic tests).
