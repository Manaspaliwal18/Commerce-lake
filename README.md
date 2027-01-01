<div align="center">

# Commerce Lake

### End-to-End E-Commerce Data Lakehouse · Medallion Architecture

[![CI](https://github.com/Manaspaliwal18/Commerce-lake/actions/workflows/ci.yml/badge.svg)](https://github.com/Manaspaliwal18/Commerce-lake/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-ETL-E25A1C?logo=apachespark&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-2.8.1-017CEE?logo=apacheairflow&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![AWS S3](https://img.shields.io/badge/AWS_S3-boto3_%7C_LocalStack-FF9900?logo=amazons3&logoColor=white)

A production-style data engineering platform (**Raw → Landing → Bronze → Silver → Gold → PostgreSQL / AWS S3**) built on the **Olist Brazilian E-Commerce** dataset (~1.55M rows across 9 relational CSVs).

[Architecture](#architecture) · [Airflow Orchestration](#airflow-orchestration) · [Star Schema](#gold-star-schema-erd) · [Why We Built This](#why-we-built-this-motive--problem-statement) · [Quickstart](#quickstart)

</div>

---

## Airflow Orchestration

<div align="center">
  <img src="docs/assets/airflow_dag_run.png" alt="Apache Airflow commercelake_dag Graph View — All Tasks Green" width="100%" />
  <br />
  <sub><em>Airflow UI Graph &amp; Grid view of <code>commercelake_dag</code> (5-stage green run from initial orchestration milestone — <code>2026-11-03</code>). The DAG has since been upgraded to the full 7-task PySpark medallion pipeline below.</em></sub>
</div>

<details>
<summary><b>Compare: Initial 5-Stage Run vs. Current 7-Task Production DAG</b></summary>

<br />

| Stage | Initial Milestone (Screenshot Above) | Current Production DAG (`dags/commercelake_dag.py`) |
| :--- | :--- | :--- |
| **Landing Check** | — | `task_validate_landing` (local check or S3 pull) |
| **Bronze** | `task_bronze_ingest` (prototype JSON) | `task_bronze_ingest` (PySpark, 8 Olist tables → Parquet) |
| **Silver** | `task_silver_clean` (prototype JSON) | `task_silver_transform` (PySpark typed, cleaned, deduped) |
| **Quality Gate** | `task_pytest_quality_gate` (inline asserts) | `task_quality_gate` (Spark DQ checks + JSON report) |
| **Gold** | `task_gold_star_schema` (single summary JSON) | `task_gold_star_schema` (4 dims + 2 facts Parquet) |
| **Warehouse** | `task_load_postgres` (single record upsert) | `task_load_postgres` (DDL + FK-safe JDBC load to Postgres 16) |
| **Cloud Sync** | — | `task_sync_s3` (uploads Bronze/Silver/Gold to S3/LocalStack) |

</details>

---

## Architecture

> GitHub renders this Mermaid diagram interactively (zoom &amp; pan supported).

```mermaid
flowchart LR
    Raw["Olist Raw CSVs\n(9 files, ~1.55M rows)"] --> Ingest["Python Ingest\n+ JSON Manifest"]
    Ingest --> Landing["Landing Zone\n(Local / S3)"]
    Landing --> Bronze["PySpark Bronze\n(Explicit Schema + Audit Cols)"]
    Bronze --> Silver["PySpark Silver\n(Typed, Cleaned, Deduped)"]
    Silver --> DQ{"Data Quality Gate\n(Spark DQ + JSON Report)"}
    DQ -- "PASS" --> Gold["PySpark Gold\n(Star Schema Parquet)"]
    DQ -- "FAIL" --> Halt["Pipeline Halted\n(DataQualityException)"]
    Gold --> PG["PostgreSQL 16\n(commercelake DW)"]
    Gold --> S3["AWS S3 / LocalStack\n(boto3 adapter)"]

    Airflow["Apache Airflow 2.8.1\n(Docker Compose)"] -. "orchestrates" .-> Landing
    Airflow -.-> Bronze
    Airflow -.-> Silver
    Airflow -.-> DQ
    Airflow -.-> Gold
    Airflow -.-> PG
    Airflow -.-> S3

    GH["GitHub Actions CI/CD\n(Ruff · pytest · DagBag · Docker)"] -. "verifies" .-> Silver
```

---

## Gold Star Schema ERD

<details open>
<summary><b>Interactive Entity-Relationship Diagram (4 Dimensions · 2 Fact Tables)</b></summary>

```mermaid
erDiagram
    dim_date ||--o{ fact_orders : "order_date_key"
    dim_customers ||--o{ fact_orders : "customer_id"
    fact_orders ||--o{ fact_order_items : "order_id"
    dim_products ||--o{ fact_order_items : "product_id"
    dim_sellers ||--o{ fact_order_items : "seller_id"
    dim_customers ||--o{ fact_order_items : "customer_id"
    dim_date ||--o{ fact_order_items : "order_date_key"

    dim_date {
        int date_key PK
        date full_date
        int year
        int quarter
        int month
        string month_name
        int day
        int day_of_week
        boolean is_weekend
    }

    dim_customers {
        string customer_id PK
        string customer_unique_id
        string customer_zip_code_prefix
        string customer_city
        string customer_state
    }

    dim_products {
        string product_id PK
        string product_category_name
        string product_category_name_english
        int product_name_length
        int product_description_length
        int product_photos_qty
        double product_weight_g
    }

    dim_sellers {
        string seller_id PK
        string seller_zip_code_prefix
        string seller_city
        string seller_state
    }

    fact_orders {
        string order_id PK
        string customer_id FK
        int order_date_key FK
        string order_status
        int delivery_delay_days
        boolean is_delivered_late
        int item_count
        double total_items_price
        double total_freight_value
        double total_payment_value
        int payment_count
        double avg_review_score
    }

    fact_order_items {
        string order_id PK,FK
        int order_item_id PK
        string product_id FK
        string seller_id FK
        string customer_id FK
        int order_date_key FK
        double price
        double freight_value
        double item_total_value
    }
```

</details>

---

## Why We Built This (Motive & Problem Statement)

### The Problem
Raw transactional e-commerce exports (Olist's 9 separate CSV files) are **not analytics-ready**:
- **Fragmented tables:** Orders, items, payments, reviews, customers, products, sellers, and category translations must be joined carefully without duplicating revenue or losing records.
- **Dirty & inconsistent data:** Timestamps arrive as strings, text has mixed casing/whitespace, zip codes lose leading zeros, product categories are in Portuguese with nulls, and source headers even contain typos (`product_name_lenght`, `product_description_lenght`).
- **Silent corruption risks:** Duplicate keys, null PKs, negative prices/freight, invalid order statuses, or orphan FKs quietly break dashboards.
- **Manual, non-repeatable scripts:** Ad-hoc notebooks lack auditability, scheduling, tests, CI checks, and cloud portability.

### Why This Architecture Is Needed
- **Medallion Lakehouse (Bronze → Silver → Gold):** Preserves raw history in Bronze, isolates cleaning in Silver, and serves BI-ready star-schema tables in Gold so pipelines can be safely reprocessed.
- **Data Quality Gates:** Fails fast *before* bad data enters PostgreSQL, writing audit reports to `logs/quality_report_*.json`.
- **Star Schema Modeling:** Enables simple, fast SQL analytics across orders, revenue, delivery SLA, categories, and sellers.
- **Orchestration & Containerization:** Airflow + Docker Compose make the entire workflow repeatable with `.env`-driven config.
- **Automated CI/CD:** GitHub Actions verifies linting, PySpark tests, Airflow DAG parsing, and Docker builds on every push/PR.
- **Cloud Portability:** `boto3` S3 storage adapter + least-privilege IAM policy work identically against **LocalStack** (zero cost) and **real AWS S3**.

---

## What We Built

| Layer | Script(s) | Key Highlights |
| :--- | :--- | :--- |
| **Profiling & Ingest** | `profile_raw_data.py`, `src/ingest.py` | Profiles CSVs; copies all 9 Olist files to `data/landing/` with JSON audit manifest |
| **Bronze (PySpark)** | `src/bronze_ingest.py` | Explicit all-string `StructType` schemas for 8 core tables; adds `_ingested_at`, `_source_file`, `_batch_id` |
| **Silver (PySpark)** | `src/silver_transforms.py`, `src/silver_pipeline.py` | Pure testable transforms: typing, normalization, typo fixes, category translation join, dedup |
| **Data Quality** | `src/data_quality.py`, `src/run_quality_checks.py` | Row count, single/composite PK null & uniqueness, non-negative values, domain & FK integrity checks |
| **Gold Star Schema** | `src/gold_star_schema.py` | Builds 4 dimensions + 2 fact tables in Parquet |
| **PostgreSQL DW** | `sql/init_star_schema.sql`, `src/gold_and_postgres.py` | Explicit PK/FK/index DDL, reverse-FK truncate, JDBC load (pre-baked JAR in Docker) |
| **Analytics SQL** | `sql/analytics_queries.sql` | Monthly revenue, late delivery by state, top categories, top sellers, review vs. lateness |
| **Orchestration** | `dags/commercelake_dag.py` | 7-task daily Airflow DAG with retries and optional S3 sync |
| **Testing & CI/CD** | `tests/`, `.github/workflows/ci.yml` | `pytest` suite (`15 passed, 1 skipped` locally; full `DagBag` check in CI/Docker) + Ruff + Docker check |
| **AWS / LocalStack** | `src/storage.py`, `infra/aws/` | `boto3` S3 adapter, least-privilege IAM policy JSON, LocalStack bootstrap script & runbook |

---

## Tech Stack

| Category | Technology | Purpose |
| :--- | :--- | :--- |
| **Language** | Python 3.11 | Ingestion, ETL, config, tests, AWS adapter |
| **Data Processing** | PySpark (`3.5.3` Docker / `4.2.0` local) | Distributed schema-enforced medallion transformations |
| **Utilities** | Pandas (`>=2.0.0,<3.0.0`) | Raw CSV profiling & landing ingestion |
| **Lake Format** | Apache Parquet | Columnar compressed storage for Bronze/Silver/Gold |
| **Warehouse** | PostgreSQL 16 + JDBC (`42.7.2`) | Gold star-schema serving database |
| **Orchestration** | Apache Airflow 2.8.1 + PostgreSQL 13 | Daily DAG scheduling, retries & UI (`LocalExecutor`) |
| **Containers** | Docker & Docker Compose | Multi-service stack + optional `--profile aws` LocalStack |
| **Quality & CI/CD** | pytest, Ruff, GitHub Actions | Unit tests, lint, DAG validation & image builds |
| **Cloud Storage** | AWS S3, IAM, `boto3`, LocalStack 3.8 | Medallion object storage & zero-cost local emulation |

---

## Datasets & File Structure

<details>
<summary><b>Olist Dataset Inventory (9 CSVs · ~1.55M rows)</b></summary>

<br />

| Dataset | Rows | Cols | Pipeline Stage |
| :--- | ---: | ---: | :--- |
| `olist_orders_dataset` | 99,441 | 8 | Landing → Bronze → Silver → Gold (`fact_orders`, `dim_date`) |
| `olist_order_items_dataset` | 112,650 | 7 | Landing → Bronze → Silver → Gold (`fact_order_items`, `fact_orders`) |
| `olist_order_payments_dataset` | 103,886 | 5 | Landing → Bronze → Silver → Gold (`fact_orders` aggregates) |
| `olist_order_reviews_dataset` | 99,224 | 7 | Landing → Bronze → Silver → Gold (`fact_orders` aggregates) |
| `olist_customers_dataset` | 99,441 | 5 | Landing → Bronze → Silver → Gold (`dim_customers`) |
| `olist_products_dataset` | 32,951 | 9 | Landing → Bronze → Silver → Gold (`dim_products`) |
| `olist_sellers_dataset` | 3,095 | 4 | Landing → Bronze → Silver → Gold (`dim_sellers`) |
| `product_category_name_translation` | 71 | 2 | Landing → Bronze → Silver (enriched into `products`) |
| `olist_geolocation_dataset` | 1,000,163 | 5 | Landing (retained for optional future enrichment) |

</details>

<details>
<summary><b>Repository File Structure</b></summary>

```text
Commerce_lake/
├── .github/workflows/ci.yml            # GitHub Actions CI: lint, pytest, DAG & Docker checks
├── dags/commercelake_dag.py            # 7-task daily Airflow DAG (real PySpark pipeline)
├── docs/assets/airflow_dag_run.png     # Airflow UI Graph & Grid run screenshot
├── infra/aws/
│   ├── README.md                       # LocalStack & real AWS S3/IAM runbook
│   ├── bootstrap_localstack.py         # Creates bucket & verifies R/W on LocalStack
│   └── iam_pipeline_policy.json        # Least-privilege S3 IAM policy template
├── sql/
│   ├── analytics_queries.sql           # 5 sample KPI queries against the star schema
│   └── init_star_schema.sql            # PostgreSQL DDL (tables, PKs, FKs, indexes)
├── src/
│   ├── __init__.py
│   ├── config.py                       # Centralized env/.env config (paths, Postgres, AWS)
│   ├── ingest.py                       # Raw CSV validation → landing copy + JSON manifest
│   ├── bronze_ingest.py                # Explicit-schema PySpark Bronze Parquet writer
│   ├── silver_transforms.py            # Pure, unit-testable Silver DataFrame transforms
│   ├── silver_pipeline.py              # Silver runner for all 8 core tables
│   ├── silver_orders.py                # Backwards-compatible wrapper for orders only
│   ├── data_quality.py                 # Reusable PySpark DQ checks & DataQualityException
│   ├── run_quality_checks.py           # CLI quality gate + JSON report writer
│   ├── gold_star_schema.py             # Builds 4 dims + 2 facts in Gold Parquet
│   ├── gold_and_postgres.py            # DDL init, FK-safe truncate & JDBC load to Postgres
│   └── storage.py                      # boto3 S3 / LocalStack upload, download & list adapter
├── tests/
│   ├── __init__.py
│   ├── conftest.py                     # Shared local PySpark session fixture
│   ├── test_dag_integrity.py           # AST parse + Airflow DagBag validation
│   ├── test_data_quality.py            # Pass/fail tests for every DQ check
│   ├── test_gold_star_schema.py        # Tests dim_date, fact_orders & fact_order_items logic
│   ├── test_silver_transformations.py  # Tests real Silver transform functions
│   └── test_storage.py                 # Mocked boto3 S3 storage adapter tests
├── .env.example                        # Environment variable template (no real secrets)
├── .gitignore                          # Excludes venv, data, .env, logs, caches
├── create_db.py                        # Optional local Postgres DB creation helper
├── docker-compose.yml                  # Postgres, Airflow & optional LocalStack stack
├── Dockerfile                          # Airflow 2.8.1 + Java 17 + pre-baked Postgres JDBC JAR
├── profile_raw_data.py                 # Raw CSV schema/null profiling script
├── requirements.txt                    # Runtime & Airflow container dependencies
├── requirements-dev.txt                # Local/CI dev, test & lint dependencies
└── README.md                           # Project documentation
```

</details>

---

## Quickstart

### 1. Configure Environment
```bash
cp .env.example .env
# Update passwords and AIRFLOW__WEBSERVER__SECRET_KEY in .env
```

### 2. Run Locally (Python + PySpark)
```bash
python profile_raw_data.py
python src/ingest.py
python src/bronze_ingest.py --table all
python src/silver_pipeline.py --table all
python src/run_quality_checks.py
python src/gold_star_schema.py
```

### 3. Run Full Stack with Docker & Airflow
```bash
docker compose config --quiet
docker compose up -d --build
```
- **Airflow UI:** `http://localhost:8080`
- **Warehouse PostgreSQL:** `localhost:5432` (DB: `commercelake`)
- Trigger **`commercelake_dag`** and explore results with [`sql/analytics_queries.sql`](./sql/analytics_queries.sql).

### 4. Run Tests & Linting
```bash
pytest -v
ruff check src tests dags infra/aws profile_raw_data.py create_db.py
```

### 5. Optional AWS S3 Mode (LocalStack or Real AWS)
See [`infra/aws/README.md`](./infra/aws/README.md) to emulate S3/IAM locally with `docker compose --profile aws up -d` or connect to a real AWS bucket.

---

<div align="center">
  <sub>Built by <a href="https://github.com/Manaspaliwal18">Manaspaliwal18</a> · Verified with GitHub Actions CI/CD</sub>
</div>
