# retail-data-pipeline

[![CI](https://github.com/hellosudharshan/retail-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/hellosudharshan/retail-data-pipeline/actions/workflows/ci.yml)
[![End-to-end](https://github.com/hellosudharshan/retail-data-pipeline/actions/workflows/e2e.yml/badge.svg)](https://github.com/hellosudharshan/retail-data-pipeline/actions/workflows/e2e.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A daily batch pipeline that ingests retail sales data and weather data, transforms it into a
**star schema**, checks **data quality**, and serves a **sales dashboard**.
Built with **Airflow, dbt, DuckDB, Great Expectations and Streamlit**. Everything runs
locally in Docker, at zero cost: no cloud, no accounts, no API keys.

## The problem

A retail chain with stores in 5 Indian cities wants a daily view of its sales, and wants to
know whether the weather affects them. The source data is messy, like real source data:

| Problem in the source | How the pipeline handles it |
|---|---|
| **Late-arriving records**: lines of orders placed 1-3 days earlier show up in today's file | Loaded by *load date*, reported by *order date*; flagged with `is_late_arriving` |
| **Duplicate rows** (~2%) | Removed in `stg_orders` (`row_number()` over `order_line_id`) |
| **Nulls**: missing `store_id` / `quantity` | Business rules in `int_order_lines_checked`; bad lines go to a **quarantine table** with the reason |
| **Guest checkouts** (no `customer_id`) | Mapped to an "unknown customer" row (`customer_sk = '-1'`) |
| **Customers change address** (~2% per day) | **SCD Type 2** with a dbt snapshot: full address history, point-in-time joins |
| **Reruns / backfills** | **Idempotent** loads (delete + insert per date partition) and a **watermark** |

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        G[Synthetic retail generator<br/>orders, customers,<br/>products, stores]
        W[Open-Meteo API<br/>free, no key]
    end

    subgraph Airflow DAG: retail_daily
        E[extract<br/>land Parquet<br/>data/raw/entity/dt=YYYY-MM-DD]
        V1{validate_raw<br/>Great Expectations}
        L[load<br/>DuckDB raw.*<br/>+ watermark]
        D[dbt_build<br/>staging → intermediate → marts<br/>+ SCD2 snapshot + tests]
        V2{validate_marts<br/>Great Expectations}
    end

    G --> E
    W --> E
    E --> V1
    V1 -- critical check failed --> X[DAG stops<br/>logs/alerts.log]
    V1 -- ok --> L --> D --> V2
    V2 --> DB[(DuckDB<br/>warehouse.duckdb)]
    DB --> S[Streamlit dashboard<br/>localhost:8501]
    V1 -.HTML report.-> R[data/quality/]
    V2 -.HTML report.-> R
```

- **extract** generates the day's data, calls Open-Meteo for the 5 cities and lands everything
  as Parquet, partitioned by date. If days were missed, it catches up from the watermark.
- **validate_raw** is the gate. If a critical check fails, nothing is loaded into the warehouse
  and the run stops.
- **load** replaces that day's partition in the DuckDB `raw` tables, in one transaction.
- **dbt_build** runs every model, the snapshot and all dbt tests, in dependency order.
- **validate_marts** checks the star schema after transformation.
- Retries: 2 for extract/load/dbt, 0 for quality checks (bad data doesn't fix itself).
  A final failure writes a line to `logs/alerts.log`.

## Data model (star schema)

```mermaid
erDiagram
    fct_sales }o--|| dim_date : date_key
    fct_sales }o--|| dim_customer : customer_sk
    fct_sales }o--|| dim_product : product_id
    fct_sales }o--|| dim_store : store_id

    fct_sales {
        varchar order_line_id PK
        varchar order_id
        date date_key FK
        timestamp order_ts
        varchar customer_sk FK "version valid at order time"
        varchar product_id FK
        varchar store_id FK
        int quantity
        double unit_price
        double revenue
        boolean is_late_arriving
    }
    dim_customer {
        varchar customer_sk PK "one row per version (SCD2)"
        varchar customer_id
        varchar address
        varchar city
        timestamp valid_from
        timestamp valid_to
        boolean is_current
    }
    dim_product {
        varchar product_id PK
        varchar product_name
        varchar category
        double list_price
    }
    dim_store {
        varchar store_id PK
        varchar store_name
        varchar city
        varchar state
    }
    dim_date {
        date date_key PK
        int year_number
        int month_number
        varchar day_name
        boolean is_weekend
    }
```

Also built: `quarantine.quarantine_order_lines` (rejected lines + reason) and
`marts.agg_city_daily_sales_weather` (revenue per city and day next to the weather, for the dashboard).

## Run it in 3 commands

You need Docker and `make`. Nothing else, no accounts.

```bash
git clone https://github.com/hellosudharshan/retail-data-pipeline && cd retail-data-pipeline
make up                                     # Airflow on :8080, dashboard on :8501
make backfill START=2026-11-23 END=2026-11-29 && make run-day DATE=2026-11-30
```

Then open http://localhost:8501 (dashboard) and http://localhost:8080 (Airflow, no login locally).

| Command | What it does |
|---|---|
| `make up` | Build and start Postgres (Airflow metadata), Airflow and the dashboard |
| `make run-day DATE=YYYY-MM-DD` | Run the whole DAG for one day |
| `make backfill START=... END=...` | One DAG run per day, in order |
| `make stats` | Row counts, duplicate count, quarantine size, watermark |
| `make test` | pytest inside the container |
| `make down` | Stop everything |

Weather comes from Open-Meteo (recent past days use its forecast API, older days its
archive API). Without internet, set
`WEATHER_MODE=offline` in `.env`: the pipeline then uses synthetic weather, clearly labelled
`offline-synthetic` in the data and on the dashboard.

## Screenshots

**Airflow DAG**: extract → validate_raw → load → dbt_build → validate_marts. The red run in
the history is a deliberate test: a critical quality check failed, the DAG stopped and nothing
was loaded.

![Airflow DAG](docs/images/airflow_dag.png)

**dbt lineage**: sources → staging → snapshot / intermediate → marts and quarantine

![dbt lineage graph](docs/images/dbt_lineage.png)

**Dashboard**: daily revenue, top products, sales by city, weather vs sales (this screenshot is
from a run with offline weather)

![Dashboard](docs/images/dashboard.png)

## Informatica → open-source mapping

I work with Informatica IICS/IDMC; this project shows the same concepts with open-source tools.

| Informatica IICS / IDMC | Here | Where |
|---|---|---|
| Mapping | dbt model (SQL `SELECT` + config) | `dbt/models/**` |
| Mapping task / reusable transformations | dbt `ref()`, macros, layers (staging → intermediate → marts) | `dbt/` |
| Workflow / taskflow | Airflow DAG | `airflow/dags/retail_daily.py` |
| Taskflow decision / stop on error | Task dependencies; a failed check fails the task, downstream tasks don't run | DAG |
| Incremental load with a parameter / `$LastRunTime` | Watermark table `raw._watermark` + dbt incremental model filtered on `_loaded_at` | `pipeline/ingest.py`, `fct_sales.sql` |
| Target "update else insert" / upsert | dbt `incremental_strategy='delete+insert'` with `unique_key` | `fct_sales.sql` |
| SCD Type 2 mapping (lookup + update strategy) | dbt snapshot (`strategy: timestamp`) | `dbt/snapshots/customers_snapshot.yml` |
| Error handling / reject table | Great Expectations (critical vs warning) + quarantine table with `reject_reason` | `pipeline/quality.py`, `quarantine_order_lines.sql` |
| Data quality rules / Data Profiling | Great Expectations suites + dbt tests (`unique`, `not_null`, `relationships`, `accepted_values`) | `pipeline/quality.py`, `*.yml` |
| Session retries / email on failure | Airflow `retries` + `on_failure_callback` writing to `logs/alerts.log` | DAG |
| Parameter file | `.env` + Airflow `{{ ds }}` templating | `.env.example`, DAG |
| Lineage in the catalog | dbt docs lineage graph | `dbt docs generate` |
| Secure Agent runtime | Docker containers on the laptop | `docker-compose.yml` |

## Verification

Everything below was actually run.

**Locally without Docker** (the same DAG on real Airflow 3.4 via `airflow dags test`,
offline weather):

| Step | Result |
|---|---|
| Backfill 2026-11-23 → 2026-11-29 (7 DAG runs) | 7 × success |
| Daily run 2026-11-30 | success |
| Rerun 2026-11-30 | success, counts identical: raw 3,309 rows, `fct_sales` 3,214 rows, **0 duplicate lines** |
| SCD2 after 8 days | 341 customer versions, 37 customers with address history |
| Quarantine | 35 lines (missing store_id / quantity) |
| Forced critical failure (prices set to -1) | `validate_raw` failed, `load`/dbt never ran, 0 rows reached DuckDB, alert written |
| `pytest` | 15 passed |
| `dbt build` | 49 passed (models, snapshot, tests) |

**In GitHub Actions with the real Docker stack and live Open-Meteo weather**
([`e2e.yml`](.github/workflows/e2e.yml), free for public repos, no cloud resources):

| Step | Result |
|---|---|
| `make up` (Postgres + Airflow + dashboard) | healthy after ~2.5 min |
| `make backfill` 2026-11-29 → 2026-12-05 | 7 × success |
| `make run-day DATE=2026-12-06` | success |
| Rerun of 2026-12-06 | `make stats` identical before/after: raw 3,380 rows, `fct_sales` 3,247 rows, **0 duplicate lines**, watermark 2026-12-06 |
| SCD2 / quarantine | 32 customers with address history, 37 quarantined lines |
| Weather | `open-meteo` (real data) |
| `make test` | 15 passed; dbt build 49 passed |
| `logs/alerts.log` | empty |

The first end-to-end run failed: Open-Meteo timed out on all 3 Airflow attempts for one
day. Retries and the failure alert worked as designed (`FAILED ... task=extract try=3` in
`logs/alerts.log`). The fix was one API request for all 5 cities plus HTTP retries with
exponential backoff. That also cut the backfill from 15 to 4 minutes.

[`ci.yml`](.github/workflows/ci.yml) runs on every push: ruff, sqlfluff, pytest, a 3-day sample
run (extract → GE raw → load → dbt build → GE marts) and a rerun that must produce identical counts.

## Project layout

```
pipeline/
  config.py      paths and the 5 stores/cities
  generator.py   synthetic retail source with late rows, duplicates, nulls, address changes
  weather.py     Open-Meteo client (forecast API for recent days, archive API for older)
  ingest.py      extract -> Parquet -> DuckDB, watermark, idempotent loads
  quality.py     Great Expectations suites for raw and marts, HTML reports
  cli.py         commands used by Airflow and make: extract, load, ingest, dates, stats
airflow/dags/retail_daily.py   the DAG
dbt/
  models/staging/       1 view per source table: rename, cast, deduplicate
  models/intermediate/  business rules -> reject_reason
  models/marts/         fct_sales, dim_customer, dim_product, dim_store, dim_date, agg table
  models/quarantine/    rejected lines
  snapshots/            SCD2 customer snapshot
  tests/                custom SCD2 tests (one current row, no overlapping versions)
dashboard/app.py        Streamlit
docker/                 Airflow image (+ separate pipeline venv) and dashboard image
tests/                  pytest: generator, ingestion, data quality
scripts/screenshots.py  the README screenshots
```

Why three Python environments? Airflow, dbt, Great Expectations and Streamlit pin conflicting
versions of shared libraries (e.g. `protobuf`). Airflow only orchestrates and calls the
pipeline's own virtualenv; the dashboard has its own image. All versions are pinned.

## Limitations

- **DuckDB is single-writer.** One pipeline run at a time (`max_active_runs=1`); the dashboard
  opens short read-only connections and can briefly fail while a load is running.
- **SCD2 history depends on processing order.** Backfilling an old day *after* newer days does
  not add the in-between address versions. Days should be backfilled in order.
- **Rows deleted at the source** are not removed from `fct_sales`. The incremental model only
  upserts what it sees.
- **The generator doesn't use the weather**, so the weather-vs-sales chart shows no real
  correlation. It shows that the join works.
- `airflow standalone` is fine on a laptop, not for production.

## Next steps: moving to Snowflake / the cloud

- **Storage:** land Parquet in S3 / GCS / ADLS instead of a local folder (same partitioning).
- **Warehouse:** swap `dbt-duckdb` for `dbt-snowflake`. The models are plain SQL; the
  `range()` in `dim_date` and a few DuckDB functions would need small changes.
  Loading becomes `COPY INTO` from an external stage (or Snowpipe).
- **Incremental:** the same `delete+insert` / `merge` strategies exist in dbt-snowflake.
- **Orchestration:** a managed Airflow (MWAA, Cloud Composer, Astronomer) with the same DAG,
  using the Snowflake / dbt Cloud operators.
- **Data quality:** keep Great Expectations, or move checks to dbt tests + Snowflake data metric
  functions; send alerts to Slack/PagerDuty instead of a log file.
- **Dashboard:** Streamlit in Snowflake, or a BI tool on the marts.

## Data sources and credits

- Weather: [Open-Meteo](https://open-meteo.com/) (free for non-commercial use, no API key).
- Retail data: synthetic, generated by `pipeline/generator.py`.

## License

[MIT](LICENSE)
