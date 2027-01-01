# Commerce Lake — End-to-End E-Commerce Data Lakehouse

**Commerce Lake** is a production-style, medallion-architecture data engineering platform (**Raw → Landing → Bronze → Silver → Gold → PostgreSQL / AWS S3**) built on the **Olist Brazilian E-Commerce** dataset (~1.55M rows across 9 relational CSV files).

It replaces fragile, ad-hoc CSV analysis and disconnected scripts with an automated, tested, containerized, and cloud-ready analytics pipeline.

---

## Why We Built This (Motive & Problem Statement)

### The Problem
Raw transactional e-commerce exports (like Olist's 9 separate CSV files) are **not ready for analytics**:
- **Fragmented across files:** Orders, line items, payments, reviews, customers, products, sellers, and category translations must be joined carefully without duplicating revenue or losing records.
- **Dirty & inconsistently typed data:** Dates arrive as strings, text fields have mixed casing and whitespace, zip codes lose leading zeros, product categories are in Portuguese with nulls, and source headers even contain typos (`product_name_lenght`, `product_description_lenght`).
- **Silent data corruption risk:** Duplicate keys, null primary keys, negative prices/freight values, invalid order statuses, or orphan foreign keys can quietly corrupt business KPIs.
- **Manual, non-repeatable execution:** Running one-off notebooks on a single machine does not scale, has no audit trail, no orchestration, no CI checks, and breaks when moving to another machine or the cloud.

### Why This Architecture Is Needed
Commerce Lake solves those problems using industry-standard data engineering practices:
- **Medallion Architecture (Bronze → Silver → Gold):** Preserves raw history in **Bronze**, isolates cleaning/typing/deduplication in **Silver**, and serves fast analytical star-schema tables in **Gold** — so bugs can be reprocessed safely from raw data without losing lineage.
- **Explicit Data Quality Gates:** Fails the pipeline *before* bad records ever reach the analytics warehouse, producing structured JSON quality reports.
- **Star Schema Modeling:** Separates facts (`fact_orders`, `fact_order_items`) from dimensions (`dim_date`, `dim_customers`, `dim_products`, `dim_sellers`) so BI tools and SQL analysts get simple, fast, accurate joins.
- **Orchestration & Reproducibility:** **Apache Airflow + Docker Compose** schedules and monitors the entire workflow identically across machines, with `.env`-driven configuration.
- **Automated Verification (CI/CD):** **GitHub Actions** automatically lints code, runs PySpark unit tests, validates the Airflow DAG, and verifies Docker builds on every push/PR.
- **Cloud Portability (AWS S3 + LocalStack):** A `boto3` storage adapter (`STORAGE_BACKEND=local|s3`) and least-privilege IAM policy allow zero-cost local emulation with **LocalStack** and seamless promotion to **real AWS S3**.

---

## What We Built (End-to-End Pipeline)

1. **Data Profiling & Raw Ingestion (`profile_raw_data.py`, `src/ingest.py`)**
   - Profiles all raw CSVs (row/column counts, data types, missing values).
   - Validates and copies all 9 Olist datasets from `data/raw/` to `data/landing/`, writing a timestamped JSON audit manifest to `logs/`.
2. **PySpark Bronze Layer (`src/bronze_ingest.py`)**
   - Reads the 8 core Olist tables using explicit all-string `StructType` schemas (preserving raw values losslessly).
   - Appends audit metadata columns: `_ingested_at`, `_source_file`, and `_batch_id`.
   - Writes idempotent Parquet files under `data/lake/bronze/<table>` (supports `--table <name|all>`).
   - *Note: `olist_geolocation_dataset.csv` (1M+ rows) stays landed in `data/landing/` for optional future geospatial enrichment.*
3. **PySpark Silver Layer (`src/silver_transforms.py`, `src/silver_pipeline.py`)**
   - Separates pure DataFrame transformation functions so unit tests run against exact production logic.
   - Casts timestamps/numerics safely (handling values like `"40.0"` → `IntegerType`), trims/normalizes text casing, zero-pads 5-digit zip prefixes, fixes Olist column typos (`lenght` → `length`), fills null categories with `"unknown"`, joins Portuguese-to-English category translations, and deduplicates on single/composite keys.
4. **Automated Data Quality Gate (`src/data_quality.py`, `src/run_quality_checks.py`)**
   - Enforces non-empty tables, no null/empty primary keys, single & composite PK uniqueness, non-negative monetary columns (`price`, `freight_value`, `payment_value`), allowed `order_status` domain values, and foreign-key referential integrity across Silver tables.
   - Writes a structured JSON report to `logs/quality_report_*.json` and raises `DataQualityException` to halt downstream loading on failure.
5. **PySpark Gold Star Schema (`src/gold_star_schema.py`)**
   - **Dimensions:** `dim_date` (generated calendar range with `YYYYMMDD` key, year/quarter/month/day/weekend), `dim_customers`, `dim_products`, `dim_sellers`.
   - **Facts:** `fact_orders` (order-grain KPIs: `delivery_delay_days`, `is_delivered_late`, `item_count`, `total_items_price`, `total_freight_value`, `total_payment_value`, `payment_count`, `avg_review_score`) and `fact_order_items` (line-item grain with `item_total_value`).
6. **PostgreSQL Warehouse Loader (`sql/init_star_schema.sql`, `src/gold_and_postgres.py`, `sql/analytics_queries.sql`)**
   - Initializes star-schema tables with explicit primary keys, foreign keys, and indexes.
   - Performs idempotent reloads (truncating in reverse FK order, then loading dimensions before facts via Spark JDBC using a pre-baked PostgreSQL JDBC driver in Docker).
   - Includes 5 business analytics SQL queries (monthly revenue, late delivery rate by state, top product categories, top sellers, review scores for on-time vs. late deliveries).
7. **Apache Airflow Orchestration & Docker Stack (`dags/commercelake_dag.py`, `Dockerfile`, `docker-compose.yml`)**
   - Multi-service Docker Compose setup: `postgres` (PostgreSQL 16 warehouse), `airflow-metadata` (PostgreSQL 13), `airflow-init`, `airflow-webserver` (`:8080`), `airflow-scheduler`, and optional `localstack` (`--profile aws`, `:4566`).
   - 7-task daily DAG (`commercelake_dag`):
     `task_validate_landing >> task_bronze_ingest >> task_silver_transform >> task_quality_gate >> task_gold_star_schema >> task_load_postgres >> task_sync_s3`
8. **Testing & GitHub Actions CI/CD (`tests/`, `.github/workflows/ci.yml`)**
   - `pytest` suite testing real Silver transformations, Gold star-schema metrics, data quality pass/fail assertions, mocked S3 storage operations, and Airflow DAG syntax/structure.
   - CI pipeline running **Ruff lint + PySpark pytest**, **Airflow `DagBag` validation**, and **Docker Compose / image build checks** on push and pull requests.
9. **AWS S3, IAM & LocalStack Layer (`src/storage.py`, `infra/aws/`)**
   - `boto3` adapter preserving `landing/`, `bronze/`, `silver/`, `gold/` prefixes in S3 (skipping `.crc` files) and supporting both real AWS credentials and LocalStack `AWS_ENDPOINT_URL`.
   - Includes a least-privilege IAM policy (`infra/aws/iam_pipeline_policy.json`), a LocalStack bucket bootstrap script, and an AWS migration guide (`infra/aws/README.md`).

---

## Architecture Diagram

```text
Olist Raw CSVs (data/raw/ — 9 files)
  └─▶ Python Ingestion + Audit Manifest (src/ingest.py)
        └─▶ Landing Zone (local or S3)
              └─▶ PySpark Bronze (Parquet + Audit Cols, src/bronze_ingest.py)
                    └─▶ PySpark Silver (Typed, Cleaned, Deduped, src/silver_pipeline.py)
                          └─▶ Data Quality Gate (src/run_quality_checks.py → logs/quality_report_*.json)
                                └─▶ PySpark Gold Star Schema (src/gold_star_schema.py)
                                      ├─▶ PostgreSQL 16 Warehouse (src/gold_and_postgres.py)
                                      └─▶ AWS S3 / LocalStack (src/storage.py)

Orchestrated by: Apache Airflow 2.8.1 (Docker Compose)
Verified by:     pytest + Ruff + GitHub Actions CI/CD
```

---

## Tech Stack

| Category | Technology | Role in Commerce Lake |
| :--- | :--- | :--- |
| **Language** | Python 3.11 | Core ingestion, config, orchestration, tests, storage adapter |
| **Data Processing** | PySpark (`3.5.3` in Docker, `4.2.0` local venv) | Distributed schema-enforced ETL across Bronze, Silver, and Gold |
| **Tabular / Utility** | Pandas (`>=2.0.0,<3.0.0`) | Raw CSV profiling and landing ingestion engine |
| **Storage Format** | Apache Parquet | Columnar, compressed storage for medallion lake layers |
| **Warehouse** | PostgreSQL 16 + JDBC (`postgresql-42.7.2.jar`) | Serving the Gold star schema with PKs, FKs, and indexes |
| **Orchestration** | Apache Airflow 2.8.1 (`LocalExecutor`) + PostgreSQL 13 | Daily DAG scheduling, retries, monitoring, and metadata DB |
| **Containerization** | Docker & Docker Compose | Reproducible multi-service local stack (+ optional `aws` profile) |
| **Testing & Quality** | pytest, custom Spark DQ framework, Ruff | Unit tests, runtime data quality gates, and linting |
| **CI/CD** | GitHub Actions | Automated lint, PySpark tests, DAG validation, and Docker build |
| **Cloud / Object Storage** | AWS S3, IAM, `boto3`, LocalStack 3.8 | Cloud lake storage, least-privilege access, free local emulation |

---

## Datasets Used (Olist Brazilian E-Commerce)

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

---

## File Structure

```text
Commerce_lake/
├── .github/
│   └── workflows/
│       └── ci.yml                      # GitHub Actions CI: lint, pytest, DAG check, Docker check
├── dags/
│   └── commercelake_dag.py             # 7-task daily Airflow DAG running real PySpark pipeline
├── infra/
│   └── aws/
│       ├── README.md                   # LocalStack & real AWS S3/IAM runbook
│       ├── bootstrap_localstack.py     # Creates bucket & verifies R/W on LocalStack
│       └── iam_pipeline_policy.json    # Least-privilege S3 IAM policy template
├── logs/                               # Ingestion manifests & quality reports (gitignored)
├── plugins/                            # Reserved for custom Airflow plugins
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
├── data/                               # Local raw, landing & lake Parquet data (gitignored)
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

### 3. Run the Full Stack with Docker & Airflow
```bash
docker compose config --quiet
docker compose up -d --build
```
- **Airflow UI:** `http://localhost:8080`
- **Warehouse PostgreSQL:** `localhost:5432` (database: `commercelake`)
- Trigger **`commercelake_dag`** in the Airflow UI, then explore results using [`sql/analytics_queries.sql`](./sql/analytics_queries.sql).

### 4. Run Tests & Linting
```bash
pytest -v
ruff check src tests dags infra/aws profile_raw_data.py create_db.py
```
> Current local verification: `pytest` passes **15/15** executed tests (`1 skipped` for `test_dag_loads_in_airflow_dagbag`, which runs automatically inside Docker and GitHub Actions where Airflow is installed).

### 5. Optional AWS S3 Mode (LocalStack or Real AWS)
See [`infra/aws/README.md`](./infra/aws/README.md) to run with LocalStack (`docker compose --profile aws up -d`) at zero AWS cost or connect directly to a real AWS S3 bucket using least-privilege IAM.

---

## CI/CD

GitHub Actions workflow [`.github/workflows/ci.yml`](./.github/workflows/ci.yml) runs automatically on pushes and pull requests to `main`/`master`:
1. **`lint-and-test`** — Installs `requirements-dev.txt`, runs `ruff check`, and runs `pytest -v` with Java 17 & PySpark.
2. **`airflow-dag-validation`** — Initializes Airflow metadata DB and verifies `dags/commercelake_dag.py` loads in `DagBag` with zero import errors and all 7 expected tasks.
3. **`docker-check`** — Validates `docker-compose.yml` (default and `aws` profiles) and builds the custom Airflow Docker image.
