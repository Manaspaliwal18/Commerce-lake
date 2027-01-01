"""Airflow DAG orchestrating the real Commerce Lake PySpark medallion pipeline."""

from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

SRC_DIR = str(Path("/opt/airflow/src"))
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

default_args = {
    "owner": "commerce_lake",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def _validate_landing() -> None:
    from bronze_ingest import BRONZE_TABLES
    from config import LANDING_DIR, get_storage_config
    from storage import download_prefix_from_s3

    storage_cfg = get_storage_config()
    if storage_cfg.backend == "s3":
        print(f"[LANDING] Syncing landing zone from s3://{storage_cfg.bucket}/landing/")
        download_prefix_from_s3("landing/", LANDING_DIR)

    missing = [
        csv_name
        for csv_name, _ in BRONZE_TABLES.values()
        if not (LANDING_DIR / csv_name).exists()
    ]
    if missing:
        raise FileNotFoundError(
            f"Missing landing CSV files in {LANDING_DIR}: {missing}"
        )
    print(f"[SUCCESS] All {len(BRONZE_TABLES)} required landing CSVs verified.")


def _run_bronze_ingest() -> None:
    from bronze_ingest import get_spark_session, ingest_all_to_bronze

    spark = get_spark_session("CommerceLake-Airflow-Bronze")
    spark.sparkContext.setLogLevel("WARN")
    try:
        counts = ingest_all_to_bronze(spark)
        print(f"[BRONZE SUMMARY] {counts}")
    finally:
        spark.stop()


def _run_silver_transform() -> None:
    from silver_pipeline import get_spark_session, process_all_silver_tables

    spark = get_spark_session("CommerceLake-Airflow-Silver")
    spark.sparkContext.setLogLevel("WARN")
    try:
        counts = process_all_silver_tables(spark)
        print(f"[SILVER SUMMARY] {counts}")
    finally:
        spark.stop()


def _run_quality_gate() -> None:
    from run_quality_checks import get_spark_session, run_silver_quality_gate

    spark = get_spark_session("CommerceLake-Airflow-QualityGate")
    spark.sparkContext.setLogLevel("WARN")
    try:
        report_path = run_silver_quality_gate(spark)
        print(f"[QUALITY GATE] Passed. Report saved to {report_path}")
    finally:
        spark.stop()


def _run_gold_star_schema() -> None:
    from gold_star_schema import build_star_schema, get_spark_session

    spark = get_spark_session("CommerceLake-Airflow-Gold")
    spark.sparkContext.setLogLevel("WARN")
    try:
        counts = build_star_schema(spark)
        print(f"[GOLD SUMMARY] {counts}")
    finally:
        spark.stop()


def _run_load_postgres() -> None:
    from gold_and_postgres import get_spark_session, load_gold_to_postgres

    spark = get_spark_session("CommerceLake-Airflow-Postgres")
    spark.sparkContext.setLogLevel("WARN")
    try:
        counts = load_gold_to_postgres(spark)
        print(f"[POSTGRES SUMMARY] {counts}")
    finally:
        spark.stop()


def _run_sync_s3() -> None:
    from config import BRONZE_DIR, GOLD_DIR, SILVER_DIR, get_storage_config
    from storage import ensure_bucket_exists, upload_directory_to_s3

    storage_cfg = get_storage_config()
    if storage_cfg.backend != "s3":
        print(
            f"[S3 SYNC] STORAGE_BACKEND={storage_cfg.backend!r}; skipping S3 upload."
        )
        return

    ensure_bucket_exists()
    for layer_name, local_dir in [
        ("bronze", BRONZE_DIR),
        ("silver", SILVER_DIR),
        ("gold", GOLD_DIR),
    ]:
        uploaded = upload_directory_to_s3(local_dir, f"{layer_name}/")
        print(f"[S3 SYNC] Uploaded {uploaded} files to s3://{storage_cfg.bucket}/{layer_name}/")


with DAG(
    dag_id="commercelake_dag",
    default_args=default_args,
    description="Commerce Lake end-to-end PySpark medallion pipeline (Olist)",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["commerce-lake", "pyspark", "medallion", "postgres"],
) as dag:
    # Ensure Airflow tasks resolve local modules regardless of working directory
    os.environ.setdefault("PYTHONPATH", SRC_DIR)

    task_validate_landing = PythonOperator(
        task_id="task_validate_landing",
        python_callable=_validate_landing,
    )

    task_bronze_ingest = PythonOperator(
        task_id="task_bronze_ingest",
        python_callable=_run_bronze_ingest,
    )

    task_silver_transform = PythonOperator(
        task_id="task_silver_transform",
        python_callable=_run_silver_transform,
    )

    task_quality_gate = PythonOperator(
        task_id="task_quality_gate",
        python_callable=_run_quality_gate,
    )

    task_gold_star_schema = PythonOperator(
        task_id="task_gold_star_schema",
        python_callable=_run_gold_star_schema,
    )

    task_load_postgres = PythonOperator(
        task_id="task_load_postgres",
        python_callable=_run_load_postgres,
    )

    task_sync_s3 = PythonOperator(
        task_id="task_sync_s3",
        python_callable=_run_sync_s3,
    )

    (
        task_validate_landing
        >> task_bronze_ingest
        >> task_silver_transform
        >> task_quality_gate
        >> task_gold_star_schema
        >> task_load_postgres
        >> task_sync_s3
    )
